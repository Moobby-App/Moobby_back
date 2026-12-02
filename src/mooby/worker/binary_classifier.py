"""Validated loader for the supplied binary predictor; no severity or fallback."""
import hashlib
import importlib.metadata
import io
import json
from pathlib import Path
from types import ModuleType


DEFAULT_BINARY_ARTIFACT_DIR = Path(__file__).resolve().parent / 'artifacts/krl_binary_v1'


def load_binary_predictor(directory=DEFAULT_BINARY_ARTIFACT_DIR):
    directory = Path(directory)
    manifest = json.loads((directory / 'artifact_manifest.json').read_text())
    payloads = {}
    for name in ('metadata.json', 'requirements-inference.txt', 'inference.py', 'model.joblib'):
        payloads[name] = (directory / name).read_bytes()
        if hashlib.sha256(payloads[name]).hexdigest() != manifest['sha256'][name]:
            raise ValueError('binary artifact checksum mismatch')
    metadata = json.loads(payloads['metadata.json'])
    if (metadata['model_version'] != 'krl_binary_v1' or metadata['severity'] is not False
            or metadata['task'] != 'binary_disruption'
            or metadata['threshold'] != manifest['threshold']):
        raise ValueError('unsupported binary metadata')
    for package, expected in manifest['runtime_requirements'].items():
        if importlib.metadata.version(package) != expected:
            raise RuntimeError('binary dependency mismatch')
    # Execute the exact supplied, checksum-verified inference implementation.
    # This is a trusted local deployment artifact, never a user-upload endpoint.
    reference = ModuleType('mooby_supplied_binary_inference')
    reference.__file__ = str(directory / 'inference.py')
    exec(compile(payloads['inference.py'], reference.__file__, 'exec'), reference.__dict__)
    import joblib
    import numpy as np
    model = joblib.load(io.BytesIO(payloads['model.joblib']))
    if (set(model.classes_) != {0, 1}
            or any(not isinstance(v, (int, np.integer)) for v in model.classes_)
            or set(model.feature_names_in_) != {'text', 'text_nospace'}):
        raise ValueError('unexpected binary model contract')
    predictor = reference.Predictor(model, metadata['threshold'])
    return predictor, manifest['sha256']['model.joblib'], metadata['model_version']
