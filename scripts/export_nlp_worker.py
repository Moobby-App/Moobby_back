"""Export a local, private portable image package. No registry/cloud calls."""
import argparse
import gzip
import hashlib
import json
from pathlib import Path
import shutil
import subprocess

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--image', default='mooby-nlp-worker:portable')
    parser.add_argument('--output', type=Path, default=ROOT / '.local/worker/migration')
    args = parser.parse_args()
    docker = shutil.which('docker') or '/Applications/Docker.app/Contents/Resources/bin/docker'
    inspected = subprocess.run([docker, 'image', 'inspect', args.image], check=True,
                               capture_output=True, text=True)
    info = json.loads(inspected.stdout)[0]
    if (info['Os'], info['Architecture']) != ('linux', 'amd64'):
        parser.error('expected a tested linux/amd64 image')
    forbidden = ('WORKER_DATABASE_URL=', 'APP_API_DATABASE_URL=', 'APP_API_BEARER_TOKEN=',
                 'AWS_ACCESS_KEY_ID=', 'AWS_SECRET_ACCESS_KEY=', 'GOOGLE_APPLICATION_CREDENTIALS=')
    if any(value.startswith(forbidden) for value in info['Config'].get('Env', [])):
        parser.error('runtime credentials must not be baked into the image')
    if args.output.exists() and any(args.output.iterdir()):
        parser.error('output must be empty; choose another directory')
    args.output.mkdir(parents=True, exist_ok=True)
    archive = args.output / 'mooby-nlp-worker-linux-amd64.tar.gz'
    temporary = archive.with_suffix('.gz.part')
    with subprocess.Popen([docker, 'image', 'save', args.image], stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL) as process:
        try:
            with gzip.open(temporary, 'wb', compresslevel=1) as compressed:
                shutil.copyfileobj(process.stdout, compressed)
            if process.wait(timeout=30):
                raise RuntimeError('image_export_failed')
        finally:
            process.stdout.close()
            if process.poll() is None:
                process.terminate()
    temporary.replace(archive)
    with archive.open('rb') as handle:
        digest = hashlib.file_digest(handle, 'sha256').hexdigest()
    (args.output / 'SHA256SUMS').write_text(f'{digest}  {archive.name}\n')
    for source, target in [('README.md', 'README.md'), ('worker.env.example', 'worker.env.example')]:
        shutil.copy2(ROOT / 'ops/containers' / source, args.output / target)
    metadata = dict(image=args.image, image_id=info['Id'], platform='linux/amd64',
                    archive=archive.name, archive_bytes=archive.stat().st_size,
                    archive_sha256=digest, image_unpacked_bytes=info['Size'],
                    user=info['Config']['User'], entrypoint=info['Config']['Entrypoint'],
                    default_command=info['Config']['Cmd'], credentials_included=False,
                    classifier_version='krl_binary_severity_v1',
                    embedding_model='intfloat/multilingual-e5-small')
    preflight_file = ROOT / '.local/worker/portable-container-preflight.json'
    probe_file = ROOT / '.local/worker/portable-model-probe.json'
    if preflight_file.exists() and probe_file.exists():
        preflight = json.loads(preflight_file.read_text())
        probe = json.loads(probe_file.read_text())
        if preflight.get('image') == args.image and preflight.get('exit_code') == 0 and probe.get('status') == 'completed':
            metadata['verification'] = dict(database_preflight=preflight, offline_model_probe=probe)
    (args.output / 'image-metadata.json').write_text(json.dumps(metadata, indent=2) + '\n')
    print(json.dumps(dict(status='exported', directory=str(args.output),
                          archive_bytes=archive.stat().st_size, sha256=digest)))


if __name__ == '__main__':
    main()
