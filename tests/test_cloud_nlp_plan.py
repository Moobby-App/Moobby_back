"""Deployment rendering never embeds a database URL or activates processing."""
from pathlib import Path
import json
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from plan_cloud_nlp import job_spec


class PlanTests(unittest.TestCase):
    def test_preflight_one_task_no_retries_secret_reference_only(self):
        project = 'test-cloud-project'
        spec = job_spec(project, f'asia-southeast2-docker.pkg.dev/{project}/mooby-nlp/worker:test',
                        dict(expected_project_ref='test-ref', pipeline_version='existing-v1'), 'trusted')
        execution = spec['spec']['template']['spec']
        self.assertEqual(execution['taskCount'], 1)
        task = execution['template']['spec']
        self.assertEqual(task['maxRetries'], 0)
        container = task['containers'][0]
        self.assertEqual(container['args'], ['--mode', 'preflight'])
        self.assertNotIn('postgresql://', json.dumps(spec))
        secret = next(v for v in container['env'] if v['name'] == 'WORKER_DATABASE_URL')
        self.assertEqual(secret['valueFrom']['secretKeyRef']['key'], '1')

    def test_other_project_image_and_unpinned_secret_rejected(self):
        for image, version in [('asia-southeast2-docker.pkg.dev/other/mooby-nlp/worker:test', '1'),
                               ('asia-southeast2-docker.pkg.dev/test-cloud-project/mooby-nlp/worker:test', 'latest')]:
            with self.assertRaises(ValueError):
                job_spec('test-cloud-project', image, {}, '', version)


if __name__ == '__main__':
    unittest.main()
