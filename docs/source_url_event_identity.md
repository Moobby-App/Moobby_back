# Source-link event identity

Migration 020 and the worker resolve repeated source posts by canonical URL, not
collector snapshot ID, raw-content UUID, capture hash or pipeline version.

For X/Twitter, supported host aliases, author handles, tracking query parameters,
fragments and photo/video suffixes resolve to `https://x.com/i/status/<post-id>`.
Different posts remain separate: this is source deduplication, not a claim that
different tweets describe the same operational incident. Generic HTTPS links keep
their path/query semantics and lose only their fragment.

The resolver takes a transaction-scoped advisory lock on the canonical URL. It
reuses the earliest historical event for that source; otherwise a URL-based UUID5
provides a stable new event ID. The latest version is compared on original text,
severity and structured location. An unchanged repeat attaches source/evidence
provenance without publishing a version or refreshing expiry. Changed accepted
content appends a version under the same event ID. Withdrawn/rejected events are
not automatically promoted by repeats. The initial expiry anchor is preserved on
updates; a newly identified source uses its publication timestamp as its anchor.
The existing APNs event-ID uniqueness therefore also prevents a repeat notification.

All writes, processing audit records and outbox triggers remain atomic with the
queue completion. Worker access is via a narrowly granted SECURITY DEFINER resolver
with fixed search_path; no broad event inspection grants are introduced.

Historical duplicate events are neither deleted nor merged. A future capture of
their source resolves to the earliest event. Already queued/sent historical pushes
are not retroactively cancelled. Source completeness and multi-segment extraction
are unchanged. Collector code is not present in this repository; its separately
reported deduplication changes have not been verified here.

Validation: complete unit suite, URL parity against PostgreSQL, and rollback-only
worker-role integration for unchanged and changed source content. The rollback
test committed no event, source, evidence, processing-run or push rows. The smoke
harness uses an isolated in-memory source URL to avoid resolving real history.
