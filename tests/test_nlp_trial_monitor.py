"""Trial schedule and restoration tests with no processes, sleeps or DB calls."""
from contextlib import nullcontext
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
import monitor_nlp_trial as monitor


class MonitorTests(unittest.TestCase):
    def trial(self, failed=False):
        clock = [0.0]
        starts = []

        def spawn(*args, **kwargs):
            starts.append(clock[0])
            if failed:
                raise OSError('not logged')
            child = MagicMock()
            child.__enter__.return_value = child
            child.returncode = 0
            child.communicate.return_value = (json.dumps({'status': 'completed'}), None)
            return child

        def sleep(seconds):
            clock[0] += seconds

        config = dict(expected_project_ref='test', pipeline_version='existing', worker_id='test')
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(monitor, 'REPORT', Path(directory) / 'report.json'), \
             patch.object(monitor, 'load_configuration', return_value=(config, {})), \
             patch.object(monitor, 'single_instance', return_value=nullcontext()), \
             patch.object(monitor, 'control', return_value=0) as control, \
             patch.object(monitor.signal, 'signal'), \
             patch.object(monitor.time, 'monotonic', side_effect=lambda: clock[0]), \
             patch.object(monitor.time, 'sleep', side_effect=sleep), \
             patch.object(monitor.subprocess, 'Popen', side_effect=spawn), \
             patch('builtins.print'):
            code = monitor.main()
            report = json.loads(monitor.REPORT.read_text())
        return code, report, starts, control

    def test_six_batches_over_two_hours_then_restore(self):
        code, report, starts, control = self.trial()
        self.assertEqual(code, 0)
        self.assertEqual(starts, [0, 1200, 2400, 3600, 4800, 6000])
        self.assertEqual(report['elapsed_seconds'], 7200)
        self.assertTrue(report['worker_restored'])
        self.assertEqual(control.call_args.args[0], 'bootstrap')

    def test_child_start_failure_restores_worker_and_marks_trial_failed(self):
        code, report, _, control = self.trial(failed=True)
        self.assertEqual(code, 1)
        self.assertEqual(report['status'], 'failed')
        self.assertTrue(report['worker_restored'])
        self.assertEqual(control.call_args.args[0], 'bootstrap')


if __name__ == '__main__':
    unittest.main()
