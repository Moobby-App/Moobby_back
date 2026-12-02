"""Stage a worker-only build context, including the verified offline embedding."""
import argparse
import json
from pathlib import Path
import shutil
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--context', type=Path, default=ROOT / '.local/worker/nlp-worker-build')
    parser.add_argument('--model-dir', type=Path)
    args = parser.parse_args()
    from mooby.worker.bundle_manifest import verify_bundle
    lock = json.loads((ROOT / 'evaluation/embedding_model.lock.json').read_text())
    manifest = json.loads((ROOT / 'evaluation/embedding_model.manifest.json').read_text())
    model = args.model_dir or ROOT / '.local/worker/container-model'
    if not model.is_dir() and args.model_dir is None:
        from huggingface_hub import snapshot_download
        model = Path(snapshot_download(lock['model_id'], revision=lock['revision'], local_files_only=True))
    verify_bundle(model, manifest, lock)
    if args.context.exists() and any(args.context.iterdir()):
        parser.error('context must be empty; choose a fresh directory')
    args.context.mkdir(parents=True, exist_ok=True)
    shutil.copytree(model, args.context / 'embedding')
    (args.context / 'scripts').mkdir()
    for name in ('nlp_entrypoint.py', 'cloud_nlp_entrypoint.py', 'run_nlp_batch.py', 'worker_runtime.py', 'probe_nlp_container.py'):
        shutil.copy2(ROOT / 'scripts' / name, args.context / 'scripts' / name)
    shutil.copytree(ROOT / 'src/mooby', args.context / 'src/mooby',
                    ignore=shutil.ignore_patterns('__pycache__', 'artifacts'))
    active = Path('src/mooby/worker/artifacts/krl_binary_severity_v1')
    shutil.copytree(ROOT / active, args.context / active)
    (args.context / 'evaluation').mkdir()
    for name in ('embedding_model.lock.json', 'embedding_model.manifest.json'):
        shutil.copy2(ROOT / 'evaluation' / name, args.context / 'evaluation' / name)
    requirements = (ROOT / active / 'requirements-inference.txt').read_text()
    requirements += '\nsentence-transformers==5.1.2\ntransformers==4.57.6\nhuggingface-hub==0.36.2\n'
    (args.context / 'requirements.txt').write_text(requirements)
    (args.context / '.dockerignore').write_text(
        '*\n!Dockerfile\n!requirements.txt\n!src/\n!src/**\n!evaluation/\n!evaluation/**\n'
        '!embedding/\n!embedding/**\n!scripts/\n!scripts/**\n')
    shutil.copy2(ROOT / 'ops/containers/nlp-worker.Dockerfile', args.context / 'Dockerfile')
    print(json.dumps(dict(context=str(args.context), embedding_verified=True)))


if __name__ == '__main__':
    main()
