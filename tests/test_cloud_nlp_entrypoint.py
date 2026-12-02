"""Cloud wrapper identity, read-only preflight, overlap and timeout safeguards."""
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
import subprocess
import sys
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
import cloud_nlp_entrypoint as cloud

CONFIG = dict(expected_project_ref='abcdefghijklmnopqrst', pipeline_version='existing-v1', worker_id='cloud-test')
VALUES = dict(MOOBY_EXPECTED_PROJECT_REF=CONFIG['expected_project_ref'],
              MOOBY_PIPELINE_VERSION=CONFIG['pipeline_version'],
              WORKER_DATABASE_URL='postgresql://mooby_nlp_worker_login_dev:TEST_ONLY@db.abcdefghijklmnopqrst.supabase.co/postgres')


class CloudTests(unittest.TestCase):
    def test_wrong_database_role_rejected_before_model_or_connection(self):
        with self.assertRaises(ValueError):
            cloud.configuration(dict(VALUES, WORKER_DATABASE_URL=VALUES['WORKER_DATABASE_URL'].replace('mooby_nlp_worker_login_dev', 'postgres')))

    def test_existing_pipeline_identity_and_provenance_validated(self):
        with patch('mooby.worker.processor.WorkerSettings.from_env', return_value=SimpleNamespace(publication_basis_error=None)):
            self.assertEqual(cloud.configuration(VALUES)['pipeline_version'], 'existing-v1')
            with self.assertRaises(ValueError):
                cloud.configuration(dict(VALUES, MOOBY_PIPELINE_VERSION=''))

    def test_preflight_only_reads_database(self):
        conn = MagicMock()
        classifier = SimpleNamespace(artifact_manifest={'relevance': {'status': 'loaded'}}, version='active')
        with patch.dict('os.environ', WORKER_DATABASE_URL='postgresql://test'), \
             patch('psycopg.connect', return_value=nullcontext(conn)) as connect, \
             patch('mooby.worker.processor._process_runtime', return_value=(classifier, None)), \
             patch('mooby.worker.embedding.embed_event'):
            self.assertEqual(cloud.preflight(CONFIG)['status'], 'ready')
        self.assertIn('default_transaction_read_only=on', connect.call_args.kwargs['options'])
        self.assertTrue(all(call.args[0].startswith('SELECT ') for call in conn.execute.call_args_list))

    def batch(self, locked=True, timeout=False):
        guard = MagicMock()
        guard.transaction.return_value = nullcontext()
        guard.execute.return_value.fetchone.return_value = [locked]
        child = MagicMock()
        child.__enter__.return_value = child
        child.poll.return_value = None if timeout else 0
        child.wait.side_effect = [subprocess.TimeoutExpired('test', 50), 0] if timeout else [0]
        with patch.dict('os.environ', WORKER_DATABASE_URL='postgresql://test'), \
             patch('psycopg.connect', return_value=nullcontext(guard)), \
             patch.object(cloud.subprocess, 'Popen', return_value=child) as spawn, \
             patch.object(cloud.signal, 'signal'), \
             patch.object(cloud.os, 'killpg') as kill:
            if timeout:
                with self.assertRaises(subprocess.TimeoutExpired):
                    cloud.bounded_batch(CONFIG)
                result = None
            else:
                result = cloud.bounded_batch(CONFIG)
        return result, spawn, guard, child, kill

    def test_overlap_never_starts_worker(self):
        result, spawn, _, _, _ = self.batch(locked=False)
        spawn.assert_not_called()
        self.assertEqual(result['reason'], 'overlapping_execution')

    def test_batch_preserves_pipeline_and_uses_transaction_lock(self):
        result, spawn, guard, _, _ = self.batch()
        self.assertEqual(result['status'], 'completed')
        self.assertIn('pg_try_advisory_xact_lock', guard.execute.call_args.args[0])
        self.assertIn('existing-v1', spawn.call_args.args[0])

    def test_timeout_terminates_child_and_releases_guard(self):
        _, _, _, child, kill = self.batch(timeout=True)
        kill.assert_called_once()
        self.assertEqual(child.wait.call_args.kwargs['timeout'], 3)


if __name__ == '__main__':
    unittest.main()
