# Portable Mooby NLP container

Provider selection is deferred. This package runs the existing database-to-database
NLP worker on a Linux/amd64 container runtime. It has no HTTP endpoint and does
not collect tweets. It includes `krl_binary_severity_v1`, its pinned dependencies,
and the checksum-verified offline `intfloat/multilingual-e5-small` bundle.
Credentials and deployment accounts are supplied separately at runtime.

## Transfer the prepared image

The prepared files are under `.local/worker/migration/` (ignored by Git):

- `mooby-nlp-worker-linux-amd64.tar.gz`: image archive, including code and models.
- `SHA256SUMS`: verify this before loading.
- `image-metadata.json`: image ID, platform, size and verification results.
- `README.md` and `worker.env.example`: these instructions and empty settings.

On the destination Linux/amd64 host with Docker:

```sh
sha256sum -c SHA256SUMS
gzip -dc mooby-nlp-worker-linux-amd64.tar.gz | docker load
docker run --rm --network none --cpus 1 --memory 2g --memory-swap 2g \
  mooby-nlp-worker:portable --mode models
```

The `models` mode runs synthetic inference only, with no DB credential/network
required. The image can also be loaded locally and pushed to a private registry
after a provider is selected. It contains model artifacts and source code: keep
the archive/registry private. No account ID or cloud login is needed for loading.

## Configure and check the database

Copy `worker.env.example` to `.env.container`, restrict access (`chmod 600`), and
fill the existing Development values through a trusted local editor/secret tool.
Never print the DSN. Use the dedicated `mooby_nlp_worker_login_dev` principal and
the independently reviewed Supabase project ref. The existing URL validator also
supports Supabase pooler URLs with the project-qualified worker username.

Keep the existing pipeline version across moves; inventing a new version can
reprocess historical snapshots. Preserve the timestamp-provenance setting rather
than broadening accepted sources. The active classifier uses its supplied
decision rule, so legacy probability threshold variables are not required.

```sh
docker run --rm --cpus 1 --memory 2g --memory-swap 2g \
  --env-file .env.container mooby-nlp-worker:portable --mode preflight
```

Preflight is the image's default command. It loads both model families and checks
source/queue access in a read-only DB transaction. It does not claim/process tweets
or publish events; it is not a complete audit of write grants/schema readiness.
There is no Docker `HEALTHCHECK` or listening port because this is a finite batch.

## Run one real NLP batch after cutover

When ready to move processing, stop the old continuous/scheduled NLP worker first.
The collector and the app API can continue separately. Then:

```sh
docker run --rm --cpus 1 --memory 2g --memory-swap 2g \
  --env-file .env.container mooby-nlp-worker:portable --mode batch
```

This command reads real queued tweets and persists normal NLP results through
the existing lease/retry/publication path. One execution has a 45-second soft
processing deadline and 100-item cap; its parent waits 50 seconds and then
terminates the child process group (3-second grace, then kill). DB connection,
wrapper initialization and shutdown add overhead. A provider's own task timeout
can add a further limit later. Interrupted claims recover through queue leases.

The container exits after each batch. A future host scheduler can launch it every
20 minutes; no scheduler is installed or enabled by preparing this package.
Multiple new containers use a shared DB advisory transaction lock. Historical
Mac polling does not honor that lock, hence stopping the old NLP worker at cutover
is still necessary. Logs contain aggregates/reason codes, not tweet text or DSNs.

Use at least 2 GiB RAM initially. Model-only tests at 1 GiB passed but reached
approximately 980 MiB process RSS; the OS/runtime and real worker require headroom.
Timing on the ARM development Mac includes amd64 emulation and is not a native
cloud performance guarantee. The prepared image is amd64; ARM hosts require
emulation or a separate tested arm64 build.

## Rebuild without a previous local image

The worker Dockerfile starts directly from a pinned official Python 3.12 image.
It does **not** require `mooby-nlp-probe:local` or a cloud SDK. Build dependencies
need internet at build time; model inference is offline at runtime.

```sh
.venv/bin/python -B scripts/prepare_nlp_worker.py --context .local/worker/rebuild-context
docker build --platform linux/amd64 -t mooby-nlp-worker:portable .local/worker/rebuild-context
.venv/bin/python -B scripts/export_nlp_worker.py --output .local/worker/new-transfer-package
```

Optionally provide `--model-dir /path/to/verified/embedding` to preparation. If not
provided, it uses the staged local bundle or existing pinned Hugging Face cache;
it never downloads a new model. It refuses a nonempty context. Only allowlisted
source, active classifier artifacts, lock/manifest, runtime scripts and embedding
files enter the build context. A deny-by-default `.dockerignore` is generated.
Do not build/upload the entire repository root.

No GCP/AWS resources are created, credentials uploaded, database migrations
applied, or cost guarantees implied by this container preparation.
