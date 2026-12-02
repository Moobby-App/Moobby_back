"""Run offline synthetic NLP probes at 1/2 GiB; save aggregate Docker results."""
import json
from pathlib import Path
import shutil
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
DOCKER = shutil.which('docker') or '/Applications/Docker.app/Contents/Resources/bin/docker'
REPORT = ROOT / '.local/worker/nlp-container-results.json'


def docker(*args, **kwargs):
    return subprocess.run([DOCKER, *args], capture_output=True, text=True, **kwargs)


def main():
    report = dict(status='running', image='mooby-nlp-probe:local', platform='linux/amd64',
                  cpus=1, network='none', database_access=False, runs=[])
    REPORT.write_text(json.dumps(report, indent=2) + '\n')
    for memory in ('1g', '2g'):
        created = docker('create', '--pull=never', '--platform=linux/amd64', '--cpus=1',
                         '--memory=' + memory, '--memory-swap=' + memory,
                         '--network=none', '--read-only', '--cap-drop=ALL',
                         '--security-opt=no-new-privileges', '--pids-limit=128',
                         '--tmpfs=/tmp:rw,noexec,nosuid,size=64m',
                         '--mount', f'type=bind,src={ROOT / ".local/worker/container-model"},dst=/models/embedding,readonly',
                         report['image'], timeout=30)
        if created.returncode:
            raise RuntimeError('container_create_failed')
        container = created.stdout.strip()
        started = time.monotonic()
        result = dict(memory_limit=memory)
        try:
            try:
                completed = docker('start', '-a', container, timeout=600)
                lines = completed.stdout.strip().splitlines()
                result['probe'] = json.loads(lines[-1]) if lines else None
            except subprocess.TimeoutExpired:
                result['timed_out'] = True
                docker('kill', container, timeout=15)
            inspected = docker('inspect', '--format={{json .State}}', container, timeout=15)
            state = json.loads(inspected.stdout)
            result.update(exit_code=state['ExitCode'], oom_killed=state['OOMKilled'],
                          wall_seconds=round(time.monotonic() - started, 3))
        finally:
            docker('rm', '-f', container, timeout=15)
        report['runs'].append(result)
        REPORT.write_text(json.dumps(report, indent=2) + '\n')
        print(json.dumps(result), flush=True)
    report['status'] = 'completed'
    REPORT.write_text(json.dumps(report, indent=2) + '\n')


if __name__ == '__main__':
    main()
