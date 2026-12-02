"""Portable NLP container entrypoint: preflight or bounded database batch."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))


def configuration(values):
    config = {
        'expected_project_ref': values.get('MOOBY_EXPECTED_PROJECT_REF', ''),
        'pipeline_version': values.get('MOOBY_PIPELINE_VERSION', ''),
        'worker_id': values.get('MOOBY_WORKER_ID', 'mooby-nlp-container'),
    }
    from worker_runtime import validate_development_url
    validate_development_url(values.get('WORKER_DATABASE_URL', ''), config['expected_project_ref'])
    for key in ('pipeline_version', 'worker_id'):
        if not re.fullmatch(r'[A-Za-z0-9_.:-]{1,128}', config[key]):
            raise ValueError('invalid worker identity')
    from mooby.worker.processor import WorkerSettings
    settings = WorkerSettings.from_env(values)
    if settings.publication_basis_error is not None:
        raise ValueError('invalid timestamp provenance configuration')
    return config


def preflight(config):
    import psycopg
    from mooby.worker.processor import _process_runtime
    from mooby.worker.embedding import embed_event
    classifier, _ = _process_runtime()
    if any(v['status'] != 'loaded' for v in classifier.artifact_manifest.values()):
        raise RuntimeError('classifier_unavailable')
    embed_event('pemeriksaan model embedding lokal').validate()
    with psycopg.connect(os.environ['WORKER_DATABASE_URL'], connect_timeout=5,
                         options='-c default_transaction_read_only=on -c statement_timeout=5000') as conn:
        conn.execute('SELECT id, captured_at FROM collection.raw_snapshots WHERE false')
        conn.execute('SELECT source_snapshot_id, pipeline_version, status FROM nlp.processing_queue WHERE false')
        # Verify advisory-lock availability using an independent preflight key.
        conn.execute("SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0))",
                     ('mooby-nlp-preflight:' + config['pipeline_version'],))
    return dict(status='ready', mode='preflight', database_read_only=True,
                classifier_version=classifier.version, embedding_dimension=384)


def bounded_batch(config):
    import psycopg
    # Transaction-level lock works with transaction poolers, unlike a session
    # advisory lock. Keep this separate transaction open while the existing
    # worker commits its own queue/event transactions on another connection.
    with psycopg.connect(os.environ['WORKER_DATABASE_URL'], connect_timeout=5,
                         options='-c statement_timeout=5000 -c idle_in_transaction_session_timeout=70000') as guard:
        with guard.transaction():
            locked = guard.execute('SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0))',
                                   ('mooby-cloud-nlp:' + config['pipeline_version'],)).fetchone()[0]
            if not locked:
                return dict(status='skipped', reason='overlapping_execution')
            command = [sys.executable, '-B', str(ROOT / 'scripts/run_nlp_batch.py')]
            for key, value in config.items():
                command.extend(['--' + key.replace('_', '-'), value])
            command.extend(['--seconds', '45', '--max-items', '100'])
            with subprocess.Popen(command, stderr=subprocess.DEVNULL, start_new_session=True) as child:
                def stop(signum, frame):
                    if child.poll() is None:
                        os.killpg(child.pid, signal.SIGTERM)
                    raise InterruptedError('batch_interrupted')
                previous = {s: signal.signal(s, stop) for s in (signal.SIGTERM, signal.SIGINT)}
                try:
                    code = child.wait(timeout=50)
                    if code:
                        raise RuntimeError('batch_failed')
                finally:
                    for sig, handler in previous.items():
                        signal.signal(sig, handler)
                    if child.poll() is None:
                        os.killpg(child.pid, signal.SIGTERM)
                        try:
                            child.wait(timeout=3)
                        except subprocess.TimeoutExpired:
                            os.killpg(child.pid, signal.SIGKILL)
                            child.wait()
    return dict(status='completed', mode='batch')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', choices=('preflight', 'batch', 'models'), default='preflight')
    args = parser.parse_args()
    try:
        if args.mode == 'models':
            from probe_nlp_container import main as probe
            probe()
            return 0
        config = configuration(os.environ)
        result = preflight(config) if args.mode == 'preflight' else bounded_batch(config)
        print(json.dumps(result), flush=True)
        return 0
    except Exception as exc:
        print(json.dumps(dict(status='failed', error_type=type(exc).__name__)), flush=True)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
