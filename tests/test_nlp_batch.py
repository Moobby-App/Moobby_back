"""Bounded scheduled worker uses existing queue without resetting pipeline."""
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
import run_nlp_batch


class BatchTests(unittest.TestCase):
    def execute(self, results, *, max_items=100, ticks=None):
        config = dict(expected_project_ref='abcdefghijklmnopqrst',
                      pipeline_version='existing-v1', worker_id='trial')
        classifier = SimpleNamespace(artifact_manifest={'binary': {'status': 'loaded'}})
        with patch.dict('os.environ', WORKER_DATABASE_URL='postgresql://test'), \
             patch('worker_runtime.validate_development_url'), \
             patch('worker_runtime.single_instance', return_value=nullcontext()), \
             patch('mooby.worker.processor._process_runtime', return_value=(classifier, None)), \
             patch('mooby.worker.embedding.embed_event'), \
             patch('psycopg.connect', return_value=nullcontext(object())), \
             patch('mooby.worker.queue.enqueue_recent_snapshots', return_value=[]) as enqueue, \
             patch('mooby.worker.processor.run_available', side_effect=results) as process, \
             patch.object(run_nlp_batch.time, 'monotonic', side_effect=ticks) if ticks else nullcontext():
            result = run_nlp_batch.run_batch(config, max_items=max_items)
        return result, enqueue, process

    def test_idle_exits_without_sleep_or_creating_a_new_pipeline(self):
        result, enqueue, process = self.execute([[]])
        self.assertEqual(result['processed_count'], 0)
        self.assertEqual(process.call_count, 1)
        self.assertEqual(enqueue.call_args.kwargs['pipeline_version'], 'existing-v1')

    def test_item_cap_stops_claiming_and_counts_outcomes(self):
        outcome = SimpleNamespace(result_status='succeeded', draft_event=object())
        result, _, process = self.execute([[SimpleNamespace(outcome=outcome)]], max_items=1)
        self.assertEqual(result['accepted_event_count'], 1)
        self.assertEqual(process.call_count, 1)
        self.assertTrue(result['stopped_at_limit'])

    def test_startup_exhausting_deadline_does_not_claim_work(self):
        result, enqueue, process = self.execute([], ticks=[0, 50, 50, 50])
        process.assert_not_called()
        enqueue.assert_not_called()
        self.assertTrue(result['stopped_at_limit'])

    def test_reason_counts_never_include_free_form_source_text(self):
        outcomes = [SimpleNamespace(result_status='skipped', draft_event=None, reason_code=reason)
                    for reason in ('not_disruption', 'PRIVATE source text https://example.test')]
        result, _, _ = self.execute([[SimpleNamespace(outcome=o)] for o in outcomes], max_items=2)
        self.assertEqual(result['reason_counts'], {'not_disruption': 1})


if __name__ == '__main__':
    unittest.main()
