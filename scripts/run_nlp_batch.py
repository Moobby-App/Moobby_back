"""Bounded database-to-database NLP batch; no HTTP server or collection."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import resource
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))


def run_batch(config, *, seconds=45, max_items=100):
    import psycopg
    from psycopg.rows import dict_row
    from mooby.worker.processor import _process_runtime, run_available
    from mooby.worker.embedding import embed_event
    from mooby.worker.queue import enqueue_recent_snapshots
    from worker_runtime import single_instance, validate_development_url

    started = time.monotonic()
    counts = dict(enqueued_count=0, processed_count=0, succeeded_count=0,
                  skipped_count=0, rejected_count=0, failed_count=0,
                  accepted_event_count=0)
    reason_counts = {}
    url = os.environ['WORKER_DATABASE_URL']
    validate_development_url(url, config['expected_project_ref'])
    with single_instance(ROOT / '.local/worker/instance.lock'):
        classifier, _ = _process_runtime()
        if any(stage['status'] != 'loaded' for stage in classifier.artifact_manifest.values()):
            raise RuntimeError('classifier_unavailable')
        # Exercise embedding even on empty/negative batches: measure its real
        # cold-start memory and fail before claiming work if the bundle is absent.
        embed_event('pemeriksaan model embedding lokal').validate()
        loaded = time.monotonic() - started
        with psycopg.connect(url, row_factory=dict_row, connect_timeout=10,
                             options='-c statement_timeout=10000') as conn:
            while time.monotonic() - started < seconds and counts['processed_count'] < max_items:
                ids = enqueue_recent_snapshots(conn, pipeline_version=config['pipeline_version'],
                                               lookback_seconds=3600, batch_size=100)
                counts['enqueued_count'] += len(ids)
                results = run_available(conn, pipeline_version=config['pipeline_version'],
                                        worker_id=config['worker_id'], max_attempts=3,
                                        lease_seconds=120, transient_retry_after_seconds=30,
                                        max_items=1)
                if not results:
                    break
                for result in results:
                    counts['processed_count'] += 1
                    outcome = result.outcome
                    if outcome is None:
                        continue
                    reason = getattr(outcome, 'reason_code', None)
                    if isinstance(reason, str) and re.fullmatch(r'[a-z][a-z0-9_]{0,79}', reason):
                        reason_counts[reason] = reason_counts.get(reason, 0) + 1
                    key = {'succeeded': 'succeeded_count', 'skipped': 'skipped_count',
                           'policy_rejection': 'rejected_count', 'error': 'failed_count',
                           'format_failure': 'failed_count'}.get(outcome.result_status)
                    if key:
                        counts[key] += 1
                    if outcome.result_status == 'succeeded' and outcome.draft_event is not None:
                        counts['accepted_event_count'] += 1
    elapsed = time.monotonic() - started
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak_mib = rss / (1024 ** 2 if sys.platform == 'darwin' else 1024)
    return dict(status='completed', **counts, reason_counts=reason_counts, model_load_seconds=round(loaded, 3),
                elapsed_seconds=round(elapsed, 3), peak_rss_mib=round(peak_mib, 1),
                stopped_at_limit=(elapsed >= seconds or counts['processed_count'] >= max_items))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--expected-project-ref', required=True)
    parser.add_argument('--pipeline-version', required=True)
    parser.add_argument('--worker-id', required=True)
    parser.add_argument('--seconds', type=int, default=45)
    parser.add_argument('--max-items', type=int, default=100)
    args = parser.parse_args()
    if not 1 <= args.seconds <= 300 or not 1 <= args.max_items <= 1000:
        parser.error('invalid batch limits')
    try:
        result = run_batch(vars(args), seconds=args.seconds, max_items=args.max_items)
    except Exception as exc:
        # Never print exception messages: DB/model errors can contain private data.
        print(json.dumps(dict(status='failed', error_type=type(exc).__name__)), flush=True)
        return 1
    print(json.dumps(result), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
