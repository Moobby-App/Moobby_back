# Scheduled NLP worker: local trial and Cloud Run readiness

## Scope

The collector remains on another Mac and inserts `collection.raw_snapshots`.
The scheduled NLP process reads that database, discovers/enqueues snapshots, uses
the existing claim/lease/finish path, and persists normal model-accepted results.
There is no tweet ingestion endpoint. API/ngrok and push sender are separate.

`scripts/run_nlp_batch.py` reuses the configured stable pipeline version and the
active `krl_binary_severity_v1` classifier plus pinned multilingual E5 embeddings.
It does not retrain, create a new pipeline namespace, replay historical snapshots,
apply migrations, or change publication policy. Each process checks offline model
availability before claiming work. This includes a fixed, non-source embedding
probe even when the queue is empty, to measure cold-start memory consistently.

## Local two-hour trial

Run `.venv/bin/python -B -u scripts/monitor_nlp_trial.py` outside the restricted
sandbox so it can manage the existing user LaunchAgent and reach the database.
It reads the existing private worker JSON and `.env` without printing secrets.

The monitor temporarily unloads only `dev.mooby.worker`, confirms its shared lock
was released, and runs six fresh processes at elapsed minutes 0/20/40/60/80/100.
The observation closes at minute 120. A loaded worker is restored on completion,
batch failure, or a handled interruption. Do not launch the continuous worker
manually while the trial is running. Abrupt machine shutdown/SIGKILL cannot run
cleanup; verify/reload the original LaunchAgent in that case.

Each child has one inference thread, a 45-second soft deadline checked between
items, at most 100 processed items, 10-second DB connection/statement timeouts,
and a 90-second parent-enforced timeout (plus up to 5 seconds to terminate).
A slow item can exceed the soft deadline; an interrupted claim recovers using
the existing 120-second queue lease. A failed trial restores normal polling.

The report is `.local/worker/nlp-trial.json` (ignored by Git). It is updated about
every 30 seconds while waiting, and records UTC timestamps, safe counts, exit
codes, elapsed wall time, model load time, and process peak RSS. macOS reports
RSS bytes while Linux reports KiB; the script normalizes both to MiB.
`minimum_job_billable_seconds` is only a local estimate of Cloud Run's one-minute
minimum, not measured cloud billing or whole-container memory.

Success criteria before deployment:

- Six successful batches across the complete two-hour interval; no timeouts.
- At least one batch actually processes new collected snapshots. An empty run
  validates model loading and DB connectivity, not live NLP throughput.
- No growing backlog or repeated processing failures; inspect only aggregate
  queue/run counts through authorized read-only diagnostics.
- Memory has headroom for Linux/container overhead and a full positive batch.
- The original worker is restored and its status is checked.

## Initial observation, 2026-12-02

The first batch started at 18:41 WIB: process wall time 8.104 seconds, model load
4.480 seconds, peak process RSS 946.6 MiB, zero queued/processed snapshots.
This is insufficient headroom for a 1 GiB limit. Test 2 GiB in the Linux container;
do not extrapolate macOS performance or declare the live pipeline verified yet.

## Cloud deployment gates

There is currently no selected Google Cloud project, and `gcloud` was not found
on PATH. Docker Desktop was subsequently found in `/Applications/Docker.app` and
started for local container tests; its CLI is under `Contents/Resources/bin`.
No cloud resources were created.

After the local trial passes, prepare and validate the Linux/amd64 image with
Python 3.12, exact classifier dependency checks, and the verified pinned embedding
bundle. Keep `.env`, private datasets, local config, Apple keys, notebooks, logs,
and historical model archives outside the build/upload context. Supply the
dedicated worker DSN via a narrowly scoped Secret Manager grant. Preserve the
reviewed Development project ref and stable pipeline version. Do not upload the
whole working directory with a default source deployment.

Proposed Cloud Run Job: 1 vCPU, initially 2 GiB, one task, parallelism one, no
platform retries, finite task timeout selected after Linux tests. A single Cloud
Scheduler definition runs `*/20 * * * *`. Scheduler permissions must permit only
executing this job. Per-job parallelism does not prevent overlapping executions;
cloud-wide admission/budget and overlap protection must be implemented before
unattended activation. A local flock alone cannot provide that protection.

The user requires stopping before paid usage, rather than only alerts. Keep the
schedule disabled until atomic durable admission accounting (including failed,
manual and retried executions), remaining shared billing-account allowances,
region pricing, egress, build/image/secret/log costs, and a provider spend cap
have been reviewed. An in-container refusal still incurs a Job's minimum billed
minute. Admission must happen before starting a Job; a proposed request counter
inside the worker is not a zero-cost guarantee.

At 72 executions/day and the one-minute minimum, 31 days consume at least
133,920 vCPU-seconds at 1 vCPU and 267,840 GiB-seconds at 2 GiB. The published
instance-based allowances are 240,000 vCPU-seconds and 450,000 GiB-seconds/month,
subject to region pricing and other account usage. Both budgets, not request
counts, must be tracked. Provider spend caps are not instantaneous and do not
cover all supporting services, so they cannot establish an absolute Rp0 guarantee.

For the proposed Jakarta region (`asia-southeast2`), the supplied default rates
are $0.0000216/vCPU-second and $0.0000024/GiB-second. The free allowance is a
spending-based discount at us-central1 rates: CPU $4.32 and RAM $0.90/month.
Consequently the equivalent Jakarta allowances are 200,000 vCPU-seconds and
375,000 GiB-seconds, not the larger us-central1 second counts. At 1 vCPU/2 GiB,
the 72 one-minute daily executions use 66.96% of CPU and 71.424% of RAM allowance
in a 31-day month. The RAM ceiling corresponds to about 100.8 billed minutes/day.
Use 90 billed minutes/day as the revised planning target, with durable monthly
accounting and separate supporting-cost review before enabling cloud execution.

References:

- https://cloud.google.com/run/pricing
- https://cloud.google.com/scheduler/pricing
- https://docs.cloud.google.com/run/docs/execute/jobs-on-schedule
- https://docs.cloud.google.com/billing/docs/how-to/budgets-spend-caps

## Offline Linux container memory test

`scripts/prepare_nlp_container.py` creates an allowlisted context in
`.local/worker/container-build` and a separate, dereferenced and checksum-verified
embedding mount in `.local/worker/container-model`. The bundle is approximately
2.1 GiB on disk; disk size is not loaded RAM. The context excludes secrets,
snapshots, notebooks, and inactive classifier archives. Preparation refuses an
existing nonempty context; choose a fresh `--context` for another build.

Build from that directory only:

```sh
PATH="/Applications/Docker.app/Contents/Resources/bin:$PATH" \
  /Applications/Docker.app/Contents/Resources/bin/docker build \
  --platform linux/amd64 -t mooby-nlp-probe:local .local/worker/container-build
.venv/bin/python -B scripts/test_nlp_container.py
```

The image uses CPU-only PyTorch and pinned classifier dependencies. The probe
loads the real verified models, exercises three synthetic inputs (including a
long input), then processes 24 warm synthetic items through both classifiers
and embedding. It has no database credentials, no network, one CPU, no swap,
a read-only filesystem and model mount, and a 64 MiB temporary filesystem.
The runner tries 1 GiB and 2 GiB sequentially, records OOM/exit status plus Linux
process RSS and cgroup memory statistics, and removes only its own containers.
Results go to `.local/worker/nlp-container-results.json`.

An ARM Mac emulates amd64. Timing and memory include emulation effects and do not
constitute a native Cloud Run benchmark. File-cache accounting also contributes
to cgroup peaks while verifying the entire bundle. Passing synthetic inference
does not validate database throughput or a complete real positive-publication
batch. Do not replace the two-hour database trial with this offline probe.

### Measured container results, 2026-12-02

Both limits completed all 27 synthetic inputs with exit 0 and no OOM kill.

| Limit | Process peak RSS | Anonymous memory at end | File cache at end | Process elapsed |
| --- | --- | --- | --- | --- |
| 1 GiB | 979.4 MiB | 757.5 MiB | 248.0 MiB | 16.178 s |
| 2 GiB | 979.5 MiB | 758.4 MiB | 1246.0 MiB | 16.117 s |

Cold probe (model load plus first three inputs) was 9.5–9.6 seconds; the next
24 sequential inputs took 6.6 seconds. Whole-container wall times including
Docker startup were 17.024 and 16.926 seconds. Cgroup memory peaks reached the
configured limits because verifying the 2.1 GiB model bundle populated page cache;
this is not evidence of 2 GiB of anonymous model memory. The near-980 MiB process
peak nevertheless leaves too little room at 1 GiB for the full database worker,
catalogs, and larger real inputs. Keep 2 GiB as the initial worker test setting.
These are offline synthetic, emulated amd64 results, not a Cloud Run deployment
or an end-to-end database benchmark.
