import importlib.util
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

from mooby.worker.binary_classifier import load_binary_predictor, DEFAULT_BINARY_ARTIFACT_DIR


class BinaryClassifierTests(unittest.TestCase):
    def test_supplied_reference_equivalence(self):
        folder=Path(__file__).resolve().parents[1]/'krl_binary_v1'
        spec=importlib.util.spec_from_file_location('binary_test_reference',folder/'inference.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        expected=module.load_predictor(folder)
        actual, digest, version=load_binary_predictor()
        self.assertEqual(len(digest),64)
        self.assertEqual(version,'krl_binary_v1')
        for text in (
            'Gangguan sinyal di Stasiun Bogor, perjalanan KRL tertahan.',
            'KRL mengalami keterlambatan 20 menit di Stasiun Manggarai.',
            'Selamat pagi, perjalanan Commuter Line kembali normal.',
            'Perjalanan belum kembali normal, masih mengalami kecepatan terbatas.',
            '  ＫＲＬ\t@CommuterLine 😭 https://example.com\n',
            'Bus Transjakarta mengalami pengalihan rute.',
        ):
            self.assertEqual(actual.predict(text),expected.predict(text))

    def test_invalid_input(self):
        predictor,_,_=load_binary_predictor()
        for text in (None,123,[],{}):
            with self.assertRaises(TypeError):predictor.predict(text)
        for text in ('','  \n'):
            with self.assertRaises(ValueError):predictor.predict(text)

    def test_corruption_checked_before_deserialization(self):
        with tempfile.TemporaryDirectory() as tmp:
            shutil.copytree(DEFAULT_BINARY_ARTIFACT_DIR,Path(tmp)/'binary')
            (Path(tmp)/'binary/model.joblib').write_bytes(b'corrupt')
            with patch('joblib.load',side_effect=AssertionError('must not load')):
                with self.assertRaises(ValueError):load_binary_predictor(Path(tmp)/'binary')

    def test_runtime_mismatch_rejected(self):
        with patch('importlib.metadata.version',return_value='mismatch'):
            with self.assertRaises(RuntimeError):load_binary_predictor()
