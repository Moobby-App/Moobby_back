"""Create an allowlisted probe build context and verified offline model mount."""
import argparse
import json
from pathlib import Path
import shutil
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--model-dir', type=Path)
    parser.add_argument('--context', type=Path, default=ROOT / '.local/worker/container-build')
    parser.add_argument('--model-mount', type=Path, default=ROOT / '.local/worker/container-model')
    args = parser.parse_args()
    from mooby.worker.bundle_manifest import verify_bundle
    lock = json.loads((ROOT / 'evaluation/embedding_model.lock.json').read_text())
    manifest = json.loads((ROOT / 'evaluation/embedding_model.manifest.json').read_text())
    model = args.model_dir
    if model is None:
        from huggingface_hub import snapshot_download
        model = Path(snapshot_download(lock['model_id'], revision=lock['revision'], local_files_only=True))
    verify_bundle(model, manifest, lock)
    # Refuse stale contexts rather than uploading unrelated files placed there.
    if args.context.exists() and any(args.context.iterdir()):
        parser.error('context must be empty; choose a fresh directory')
    if args.model_mount.exists() and any(args.model_mount.iterdir()):
        verify_bundle(args.model_mount, manifest, lock)
    else:
        shutil.copytree(model, args.model_mount, symlinks=False, dirs_exist_ok=True)
        verify_bundle(args.model_mount, manifest, lock)
    args.context.mkdir(parents=True, exist_ok=True)
    shutil.copytree(ROOT / 'src/mooby', args.context / 'src/mooby',
                    ignore=shutil.ignore_patterns('__pycache__', 'artifacts'))
    active = Path('src/mooby/worker/artifacts/krl_binary_severity_v1')
    shutil.copytree(ROOT / active, args.context / active)
    (args.context / 'evaluation').mkdir()
    for name in ('embedding_model.lock.json', 'embedding_model.manifest.json'):
        shutil.copy2(ROOT / 'evaluation' / name, args.context / 'evaluation' / name)
    shutil.copy2(ROOT / 'scripts/probe_nlp_container.py', args.context / 'probe_nlp_container.py')
    shutil.copy2(ROOT / 'ops/containers/nlp-probe.Dockerfile', args.context / 'Dockerfile')
    requirements = (ROOT / active / 'requirements-inference.txt').read_text()
    requirements += '\nsentence-transformers==5.1.2\ntransformers==4.57.6\nhuggingface-hub==0.36.2\n'
    (args.context / 'requirements.txt').write_text(requirements)
    print(json.dumps({'context': str(args.context), 'model_mount': str(args.model_mount),
                      'bundle_verified': True}))


if __name__ == '__main__':
    main()
