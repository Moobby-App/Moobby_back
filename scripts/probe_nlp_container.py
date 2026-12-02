"""Offline synthetic model/memory probe. Never reads credentials or connects to DB."""
from pathlib import Path
import json
import platform
import resource
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))


def cgroup_number(name):
    try:
        return int((Path('/sys/fs/cgroup') / name).read_text().strip())
    except (OSError, ValueError):
        return None


def main():
    started = time.monotonic()
    from mooby.worker.classifier import ClassifierAdapter
    from mooby.worker.embedding import embed_event
    classifier = ClassifierAdapter.load()
    if any(value['status'] != 'loaded' for value in classifier.artifact_manifest.values()):
        raise RuntimeError('classifier_unavailable')
    texts = [
        'SIMULASI: perjalanan KRL menuju Tanah Abang terlambat karena gangguan sinyal.',
        'SIMULASI: perjalanan KRL berjalan lancar dan kembali normal.',
        'SIMULASI: gangguan perjalanan KRL di Serpong. ' * 100,
    ]
    for text in texts:
        classifier.predict_relevance(text)
        classifier.predict_severity(text)
        embed_event(text).validate()
    cold = time.monotonic() - started
    warm_started = time.monotonic()
    for index in range(24):
        text = texts[index % len(texts)]
        classifier.predict_relevance(text)
        classifier.predict_severity(text)
        embed_event(text).validate()
    peak = cgroup_number('memory.peak')
    try:
        memory_stat = dict(line.split() for line in Path('/sys/fs/cgroup/memory.stat').read_text().splitlines())
    except OSError:
        memory_stat = {}
    print(json.dumps(dict(
        status='completed', platform=platform.machine(), synthetic_only=True,
        classifier_version=classifier.version, cold_probe_seconds=round(cold, 3),
        warm_items=24, warm_seconds=round(time.monotonic() - warm_started, 3),
        elapsed_seconds=round(time.monotonic() - started, 3),
        process_peak_rss_mib=round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1),
        cgroup_peak_mib=round(peak / 1024**2, 1) if peak is not None else None,
        cgroup_anon_mib=round(int(memory_stat.get('anon', 0)) / 1024**2, 1),
        cgroup_file_cache_mib=round(int(memory_stat.get('file', 0)) / 1024**2, 1),
        cgroup_memory_limit_bytes=cgroup_number('memory.max'),
    )), flush=True)


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        print(json.dumps({'status': 'failed', 'error_type': type(exc).__name__}), flush=True)
        raise SystemExit(1)
