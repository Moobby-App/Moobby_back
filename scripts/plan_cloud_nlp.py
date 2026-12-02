"""Render Cloud Run's preflight Job spec locally; never calls cloud APIs."""
import argparse
import json
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))


def job_spec(project, image, config, provenance, secret_version='1'):
    if not re.fullmatch(r'[a-z][a-z0-9-]{4,28}[a-z0-9]', project):
        raise ValueError('invalid project ID')
    if not image.startswith(f'asia-southeast2-docker.pkg.dev/{project}/mooby-nlp/'):
        raise ValueError('image must belong to the selected project and repository')
    if not re.fullmatch(r'[1-9][0-9]*', secret_version):
        raise ValueError('pin a numeric secret version')
    env = [
        {'name': 'MOOBY_EXPECTED_PROJECT_REF', 'value': config['expected_project_ref']},
        {'name': 'MOOBY_PIPELINE_VERSION', 'value': config['pipeline_version']},
        {'name': 'MOOBY_WORKER_ID', 'value': 'mooby-cloud-nlp'},
        {'name': 'MOOBY_TRUSTED_PUBLISHED_AT_BASES', 'value': provenance},
        {'name': 'WORKER_DATABASE_URL', 'valueFrom': {'secretKeyRef': {
            'name': 'mooby-nlp-database', 'key': secret_version}}},
    ]
    return {
        'apiVersion': 'run.googleapis.com/v1', 'kind': 'Job',
        'metadata': {'name': 'mooby-nlp', 'namespace': project},
        'spec': {'template': {'spec': {
            'taskCount': 1, 'parallelism': 1,
            'template': {'spec': {
                'maxRetries': 0, 'timeoutSeconds': '60',
                'serviceAccountName': f'mooby-nlp-worker@{project}.iam.gserviceaccount.com',
                'containers': [{'image': image, 'args': ['--mode', 'preflight'],
                                'resources': {'limits': {'cpu': '1', 'memory': '2Gi'}},
                                'env': env}],
            }},
        }}},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--project', required=True)
    parser.add_argument('--image', required=True)
    parser.add_argument('--secret-version', default='1')
    args = parser.parse_args()
    from launchd_worker import load_configuration
    config, env = load_configuration()
    spec = job_spec(args.project, args.image, config,
                    env['MOOBY_TRUSTED_PUBLISHED_AT_BASES'], args.secret_version)
    out = ROOT / '.local/worker/cloud-deployment'
    out.mkdir(exist_ok=True)
    (out / 'job-preflight.json').write_text(json.dumps(spec, indent=2) + '\n')
    plan = dict(project=args.project, region='asia-southeast2',
                job='mooby-nlp', image=args.image, mode='preflight',
                tasks=1, parallelism=1, cpu=1, memory_gib=2, task_timeout_seconds=60,
                platform_retries=0, proposed_schedule='*/20 * * * *',
                scheduler_created=False, daily_planning_budget_seconds=5400,
                secret='mooby-nlp-database', secret_version=args.secret_version,
                prerequisites=[
                    'Active billing and reviewed remaining shared free allowances',
                    'Complete two-hour trial and explain skip outcomes/backlog',
                    'Approve/resolve registry storage and supporting-service costs',
                    'Implement admission accounting before starting cloud jobs',
                    'Create narrowly scoped service account and worker-only secret',
                    'Push immutable image digest and replace tag in Job spec',
                    'Run cloud read-only preflight before switching batch mode',
                    'Stop local NLP worker only after verified cloud cutover',
                ])
    (out / 'deployment-plan.json').write_text(json.dumps(plan, indent=2) + '\n')
    print(json.dumps(dict(status='rendered_only', directory=str(out), cloud_changes=False)))


if __name__ == '__main__':
    main()
