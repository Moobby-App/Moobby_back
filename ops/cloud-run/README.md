# NLP migration to Cloud Run Jobs

Cloud deployment is deferred while a provider is selected. The current delivery
is the provider-independent container in `ops/containers/README.md`; this file
retains the earlier Cloud Run preparation for reference only.

Target project: `moobby`; target region: `asia-southeast2` (Jakarta).
The collector remains on the other Mac. This worker reads snapshots and writes
normal NLP results directly to the existing Development database. No incoming
tweet endpoint, API gateway, collector, APNs sender, or migration is deployed.

## Current verified state

- Google Cloud CLI 594.0.1 was downloaded from Google's official archive and its
  published SHA256 verified. It is installed only under ignored
  `.local/worker/cloud-tools/google-cloud-sdk`; shell profiles were not modified.
- The authenticated account can access the target project. At the first check,
  `billingEnabled` was false. Run, Artifact Registry, Scheduler, and Secret Manager
  APIs were not enabled. No resource was created, image uploaded, or secret sent.
- Local `mooby-nlp-worker:local` includes the exact active classifier and verified
  offline embedding bundle. Its default command is **read-only preflight**.
- The complete worker container passed that preflight against the existing DB:
  classifier/embedding loaded, source/queue columns readable, no queue claims,
  inserts, updates, or publications. Report:
  `.local/worker/cloud-container-preflight.json`.
- Local render `.local/worker/cloud-deployment/job-preflight.json` specifies one
  task, parallelism one, 1 vCPU, 2 GiB, task timeout 60 seconds and zero platform
  retries. It references a numeric Secret Manager version rather than embedding
  the DSN. Its image tag must be replaced by the pushed immutable digest.
- The two-hour local scheduled trial is independent and must finish before a
  final cutover. See `docs/nlp_cloud_run_trial.md` and its live private report.

## Build and verify locally

The portable worker build now starts directly from the pinned official Python
base and does not require a previously built probe image. See
`ops/containers/README.md` for the provider-independent transfer package. Run:

```sh
.venv/bin/python -B scripts/prepare_nlp_worker.py
PATH="/Applications/Docker.app/Contents/Resources/bin:$PATH" \
  /Applications/Docker.app/Contents/Resources/bin/docker build \
  --platform linux/amd64 -t mooby-nlp-worker:local .local/worker/nlp-worker-build
.venv/bin/python -B scripts/plan_cloud_nlp.py \
  --project moobby \
  --image asia-southeast2-docker.pkg.dev/moobby/mooby-nlp/worker:migration-20261202
```

Preparation refuses nonempty build contexts. For a repeat build choose a fresh
`--context`; do not point Docker/source deployment at the repository root. Do not
upload `.env`, local configs, Apple keys, raw snapshots, private datasets, notebook
changes, or local CLI credentials. The local SDK/config are already under the
ignored `.local/worker` tree.

## Execution modes and overlap

`cloud_nlp_entrypoint.py --mode preflight` is read-only and validates models and
DB access. `--mode models` runs the offline synthetic memory probe without DB.
`--mode batch` invokes the existing bounded batch path with a stable pipeline
version. It takes a transaction-level advisory lock on a separate connection so
two cloud executions of the same pipeline cannot process simultaneously, even
with a transaction pooler. This lock is not honored by the historical continuous
Mac worker: the local worker must be stopped at cutover.

The batch child uses its existing soft 45-second/100-item cap, queue leases and
retries; the wrapper waits at most 50 seconds and terminates its child process
group (3-second grace, then kill). Connection/lock acquisition and interpreter
startup add overhead; the Cloud Run task timeout is a second bound, not proof of
exactly one billed minute. Abruptly interrupted claims recover through queue
leases. Platform retries stay disabled; failed queue items can be retried by a
later scheduled batch using the existing DB policy.

## Costs and activation gates

The user originally requires Rp0, with work stopped before paid usage. Jakarta
equivalent monthly allowances at the supplied default prices are 200,000
vCPU-seconds and 375,000 GiB-seconds, assuming the billing account's shared free
allowances remain unused elsewhere. One 1-vCPU/2-GiB task every 20 minutes with
one billed minute uses at least 133,920 CPU-seconds and 267,840 GiB-seconds in a
31-day month. The planning budget is 90 billed minutes/day, with a durable
monthly budget as the controlling limit. These are estimates, not hard quotas.

The tested full worker image's `docker save | gzip -1` archive is 1,902,221,447
bytes (about 1.77 GiB). Artifact Registry has 0.5 GiB-month free and charges about
$0.10/GiB-month beyond that. Continuous storage of this one image is estimated
at roughly $0.13/month; actual registry accounting/layer compression can differ.
Do not upload it under an absolute-zero-cost assumption. Image versions, scanning,
secrets, logging, networking, and build charges require their own review. Build
locally to avoid introducing Cloud Build costs.

The deployment plan remains gated on billing, the explicit storage-cost decision,
the two-hour trial, remaining account allowances and **admission accounting before
Job execution**. No scheduler has been created. A check inside a started Job
cannot prevent the minimum one-minute charge. Likewise the advisory lock avoids
duplicate processing but overlapping/refused executions can still consume quota.

For an automatic quota stop, the scheduler must call an authenticated admission
controller that atomically reserves a conservative execution allowance before
calling `jobs.run`, refuses duplicate/overlapping requests, and fails closed if
accounting is unavailable. The worker service account itself must not be able
to bypass this controller and launch Jobs. Controller/storage/metrics costs and
startup/shutdown bounds must also be included. This controller is **not yet
implemented**, so the planned 20-minute schedule must not be enabled as if it
were a guaranteed Rp0 hard cap. Native spend caps are a backup; Google's docs
explicitly allow enforcement delay and billable overruns.

## Cloud steps after prerequisites are satisfied

1. Enable Run, Artifact Registry, Secret Manager, and (only if used) Scheduler
   APIs. Create a private regional repository after the storage decision.
2. Create `mooby-nlp-worker` service identity with access only to its DB secret;
   use the existing restricted worker DSN, never an owner/admin/API DSN. Grant a
   separate scheduler/controller identity only the required execution rights.
3. Upload that one secret through stdin/API, not command arguments, source,
   image layers, or a committed file. Pin the deployed secret version.
4. Push the tested image to the target private registry. Record its digest and
   substitute it in `job-preflight.json`.
5. Deploy the preflight Job without `--execute-now`, then run one controlled
   preflight and inspect aggregate status, memory and actual billable time.
6. Finish budget admission and cost verification. After the two-hour trial and
   cloud checks pass, stop the local NLP worker and change the Job to batch mode.
   Keep pipeline identity unchanged. If cloud verification fails, restore local
   polling and leave the schedule disabled.
7. Enable the proposed `*/20 * * * *` schedule in `Asia/Jakarta` only after the
   admission/cost gates pass. Google APIs use OAuth for Scheduler invocation of
   `https://run.googleapis.com/v2/projects/.../locations/.../jobs/...:run`.

Official references read during preparation:

- Jobs, task count, retries and YAML: https://docs.cloud.google.com/run/docs/create-jobs
- Scheduled execution/OAuth: https://docs.cloud.google.com/run/docs/execute/jobs-on-schedule
- Secret injection/version pinning: https://docs.cloud.google.com/run/docs/configuring/jobs/secrets
- Compute billing/minimums: https://cloud.google.com/run/pricing
- Registry storage: https://cloud.google.com/artifact-registry/pricing
- Spend cap limitations: https://docs.cloud.google.com/billing/docs/how-to/budgets-spend-caps
- Verified CLI archive: https://docs.cloud.google.com/sdk/docs/downloads-versioned-archives
