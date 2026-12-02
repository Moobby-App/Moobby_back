"""Two-hour local trial: six fresh NLP processes, 20 minutes apart.

Temporarily unloads the existing worker and restores it on completion/failure.
Only aggregate counts/timings are written; never source text or credentials.
"""
from __future__ import annotations

import json
import math
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from launchd_worker import load_configuration
from worker_runtime import single_instance

REPORT = ROOT / '.local/worker/nlp-trial.json'


def write_report(report):
    temporary = REPORT.with_suffix('.tmp')
    temporary.write_text(json.dumps(report, indent=2) + '\n')
    temporary.replace(REPORT)


def control(*args):
    return subprocess.run(['launchctl', *args], stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL, timeout=20).returncode


def main():
    config, env = load_configuration()
    env.update(OMP_NUM_THREADS='1', OPENBLAS_NUM_THREADS='1', MKL_NUM_THREADS='1',
               VECLIB_MAXIMUM_THREADS='1', NUMEXPR_NUM_THREADS='1')
    domain = f'gui/{os.getuid()}'
    label = f'{domain}/dev.mooby.worker'
    plist = str(Path.home() / 'Library/LaunchAgents/dev.mooby.worker.plist')
    was_loaded = control('print', label) == 0
    report = dict(status='starting', started_at=datetime.now(timezone.utc).isoformat(),
                  interval_seconds=1200, duration_seconds=7200, runs=[],
                  worker_was_loaded=was_loaded, worker_restored=False,
                  platform=sys.platform, thread_limit=1)
    write_report(report)

    def interrupt(signum, frame):
        raise KeyboardInterrupt()
    signal.signal(signal.SIGTERM, interrupt)
    signal.signal(signal.SIGINT, interrupt)
    started = time.monotonic()
    unloaded = False
    try:
        if was_loaded:
            if control('bootout', label) != 0:
                raise RuntimeError('worker_unload_failed')
            unloaded = True
        # bootout is asynchronous; verify the shared lock is available first.
        for attempt in range(20):
            try:
                with single_instance(ROOT / '.local/worker/instance.lock'):
                    pass
                break
            except Exception:
                if attempt == 19:
                    raise RuntimeError('worker_lock_not_released')
                time.sleep(1)
        report['status'] = 'observing'
        for index in range(6):
            due = started + index * 1200
            while time.monotonic() < due:
                report['elapsed_seconds'] = round(time.monotonic() - started)
                write_report(report)
                time.sleep(min(30, due - time.monotonic()))
            command = [str(ROOT / '.venv/bin/python'), '-B', str(ROOT / 'scripts/run_nlp_batch.py')]
            for name in ('expected_project_ref', 'pipeline_version', 'worker_id'):
                command.extend(['--' + name.replace('_', '-'), config[name]])
            wall_start = time.monotonic()
            stamp = datetime.now(timezone.utc).isoformat()
            # Parent enforces a hard timeout; batch checks its soft deadline
            # between items. Queue leases recover claims after interrupted work.
            with subprocess.Popen(command, cwd=ROOT, env=env, stdout=subprocess.PIPE,
                                  stderr=subprocess.DEVNULL, text=True,
                                  start_new_session=True) as child:
                try:
                    stdout, _ = child.communicate(timeout=90)
                except BaseException:
                    os.killpg(child.pid, signal.SIGTERM)
                    try:
                        child.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        os.killpg(child.pid, signal.SIGKILL)
                        child.wait()
                    raise
            wall = time.monotonic() - wall_start
            result = json.loads(stdout.strip().splitlines()[-1])
            result.update(run=index + 1, started_at=stamp, exit_code=child.returncode,
                          process_wall_seconds=round(wall, 3),
                          minimum_job_billable_seconds=max(60, math.ceil(wall * 10) / 10))
            report['runs'].append(result)
            report['elapsed_seconds'] = round(time.monotonic() - started)
            write_report(report)
            print(json.dumps(result), flush=True)
            if child.returncode or result['status'] != 'completed':
                raise RuntimeError('batch_failed')
        while time.monotonic() - started < 7200:
            report['elapsed_seconds'] = round(time.monotonic() - started)
            write_report(report)
            time.sleep(min(30, 7200 - (time.monotonic() - started)))
        report['status'] = 'completed'
    except BaseException as exc:
        report.update(status='failed', error_type=type(exc).__name__)
    finally:
        if unloaded:
            report['worker_restored'] = control('bootstrap', domain, plist) == 0
        report['finished_at'] = datetime.now(timezone.utc).isoformat()
        report['elapsed_seconds'] = round(time.monotonic() - started)
        write_report(report)
        print(json.dumps({k: v for k, v in report.items() if k != 'runs'}), flush=True)
    return 0 if report['status'] == 'completed' and (not unloaded or report['worker_restored']) else 1


if __name__ == '__main__':
    with single_instance(ROOT / '.local/worker/nlp-trial.lock'):
        raise SystemExit(main())
