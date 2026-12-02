from dataclasses import replace
import importlib.util
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch
import joblib

from mooby.worker.classifier import ClassifierAdapter,ModelArtifactError
from mooby.worker.processor import process_snapshot,WorkerSettings
from test_automatic_publication import AutomaticPublicationTests,NOW

ROOT=Path(__file__).resolve().parents[1]
ARTIFACTS=ROOT/'src/mooby/worker/artifacts/krl_binary_severity_v1'
TEXTS=['Gangguan sinyal di Stasiun Bogor, perjalanan KRL tertahan.',
       'Perjalanan KRL kembali normal.',
       'KRL tabrakan di Stasiun Bogor, jalur ditutup total.',
       '  KRL\t@CommuterLine telat 20 menit di Bogor 😭 https://example.com\n',
       'Layanan belum kembali normal, masih mengalami kecepatan terbatas.',
       'Bus Transjakarta mengalami pengalihan rute.']


class CombinedClassifierTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):cls.adapter=ClassifierAdapter.load(ARTIFACTS)

    def test_reference_predictions_scores_veto_and_severity_match(self):
        folder=ROOT/'krl_binary_severity_v1'
        spec=importlib.util.spec_from_file_location('provided_combined_reference',folder/'inference.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        expected=module.load_predictor(folder)
        for text in TEXTS:
            result=expected.predict(text)
            actual=self.adapter.predict(text)
            self.assertEqual(actual['is_disruption'],bool(result['prediction']))
            self.assertEqual(actual['prediction'],result['severity'] or 'not_disruption')
            relevance=self.adapter.predict_relevance(text)
            self.assertEqual(relevance.raw_score,result['score'])
            self.assertEqual(relevance.veto_applied,result['veto_applied'])
            self.assertEqual(relevance.decision_threshold,result['threshold'])
            self.assertIsNone(relevance.confidence)

    def test_heavy_maps_to_severe_only_for_backend(self):
        prediction=self.adapter.predict_severity(TEXTS[2])
        self.assertEqual((prediction.model_label,prediction.label),('heavy','severe'))
        self.assertIsNone(prediction.confidence)

    def test_model_loads_once_and_negative_short_circuits(self):
        with patch('joblib.load',wraps=joblib.load) as loader:
            adapter=ClassifierAdapter.load(ARTIFACTS)
            self.assertEqual(loader.call_count,2)
            with patch.object(adapter.stage2.estimator,'predict',side_effect=AssertionError('forbidden')):
                self.assertFalse(adapter.predict(TEXTS[1])['is_disruption'])
            adapter.predict_many(TEXTS)
            self.assertEqual(loader.call_count,2)

    def test_invalid_inputs_and_batch(self):
        for text in (None,12,[],{}):
            with self.assertRaises(TypeError):self.adapter.predict(text)
        for text in ('',' \n'):
            with self.assertRaises(ValueError):self.adapter.predict(text)
        self.assertEqual(self.adapter.predict_many([]),[])

    def test_checksum_failure_has_no_model_fallback(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder=Path(tmp)/'model';shutil.copytree(ARTIFACTS,folder)
            (folder/'severity.joblib').write_bytes(b'corrupt')
            with patch('joblib.load',side_effect=AssertionError('do not load')):
                adapter=ClassifierAdapter.load(folder)
            self.assertTrue(all(x['status']=='unavailable' for x in adapter.artifact_manifest.values()))
            with self.assertRaises(ModelArtifactError):adapter.predict(TEXTS[0])

    def test_worker_raw_text_and_score_metadata_without_extra_threshold(self):
        fixture=AutomaticPublicationTests();fixture.setUp()
        raw='  KRL tabrakan di Stasiun Bogor, jalur ditutup total.  '
        snapshot=replace(fixture.snapshot,raw_text=raw)
        result=process_snapshot(snapshot,pipeline_version='combined-test',database_now=NOW,
            classifier=self.adapter,settings=WorkerSettings.from_env(
                {'MOOBY_TRUSTED_PUBLISHED_AT_BASES':'page_timestamp'}),station_catalog=fixture.catalog)
        self.assertEqual(result.result_status,'succeeded')
        self.assertEqual(result.draft_event.severity,'severe')
        self.assertEqual(result.draft_event.raw_text,raw)
        self.assertIsNone(result.result_metadata['thresholds'])
        self.assertIsNotNone(result.result_metadata['relevance_prediction']['raw_score'])

    def test_new_model_is_not_blocked_by_old_keyword_prefilter(self):
        fixture=AutomaticPublicationTests();fixture.setUp()
        result=process_snapshot(replace(fixture.snapshot,raw_text='KRL telat di Bogor.'),
            pipeline_version='combined-test',database_now=NOW,classifier=self.adapter,
            settings=WorkerSettings.from_env({'MOOBY_TRUSTED_PUBLISHED_AT_BASES':'page_timestamp'}),
            station_catalog=fixture.catalog)
        self.assertNotEqual(result.reason_code,'keyword_prefilter_no_match')


class PushFloodControlTests(unittest.TestCase):
    def test_claim_limits_each_device_and_rechecks_route(self):
        from unittest.mock import MagicMock
        from mooby.worker.push_sender import claim
        connection=MagicMock()
        claim(connection,environment='production',topic='test.app')
        sql=connection.execute.call_args.args[0]
        self.assertIn("interval '5 minutes'",sql)
        self.assertIn('recent.installation_id=q.installation_id',sql)
        self.assertIn('FOR UPDATE OF q,d SKIP LOCKED',sql)
        self.assertIn('v.affected_station_ids && d.station_ids',sql)

    def test_replay_trigger_has_explicit_suppression(self):
        sql=(ROOT/'migrations/021_push_refresh_suppression.sql').read_text()
        self.assertIn("current_setting('mooby.suppress_push',true)='on'",sql)
