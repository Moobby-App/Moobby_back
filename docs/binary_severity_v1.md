# Binary + severity v1 deployment

`model_config.py` selects module-relative `artifacts/krl_binary_severity_v1`.
`ClassifierAdapter.load()` dispatches to `BinarySeverityAdapter`; both models load
once and are cached by the existing worker runtime and API mock feed cache.
Historical Hybrid/binary-only packages remain available on disk, with no automatic
fallback. Exact checksums and installed dependency versions are checked before
trusted local joblib/inference deserialization. Backend Python 3.12 was exercised
against artifacts exported on 3.14.3, without load warnings.

The original binary preprocessing, threshold `0.6354524185186388`, recovery veto,
severity preprocessing and fitted parameters are unchanged. A raw binary score is
recorded as `raw_score`, never a calibrated confidence. The internal adapter keeps
probabilities/confidence null to avoid applying legacy probability thresholds on
top of the supplied decision rule. `heavy` maps to existing storage/API `severe`.
HTTP routes, authentication, database DSNs, registration preferences, APNs topic
and environment, feed payloads and expiry lifetimes are unchanged.

The new binary model evaluates incoming text without the old keyword-only intake
gate. Publication still requires trusted timestamps, resolved station/path and an
exact source evidence quote. Specific keyword+station sentences are preferred;
model-accepted text without such a sentence can use a unique station-containing
source sentence. Ambiguous evidence still blocks publication. NLP matching
normalization is separate from each model's original raw-text preprocessing.

## Refresh and provenance

`scripts/refresh_classifier.py --output-dir <private-run-directory>` audits all
captured snapshots without publication or APNs calls. It records exact supplied
predictions, score, veto, threshold and severity probabilities, input hashes,
source links and the cutoff. Repeated identical raw texts reuse identical inference
results while retaining one audit record per snapshot.

`--apply` requires a paused sender and migration 021. It persists a distinct
`model-audit-*` pipeline for every snapshot: these successful model inferences do
not mean successful publication. `result_metadata.stage=model_inference_only`
distinguishes that audit from the publication replay pipeline. Reconciliation uses
the latest snapshot per canonical URL and retains source/evidence history. It
withdraws duplicate source events and old-model positives rejected by the new
model, with before-state and actions in private audit artifacts. It does not delete
collector data, reset publication dates, train or fit any model.

Historical positives are not all newly published. Existing events and currently
unexpired candidates undergo the normal location/evidence/embedding checks. The
explicit historical replay flag bypasses only intake age, records its use, and
keeps the real clock and original dates. Expiry is not extended. Publication uses
`SET LOCAL mooby.suppress_push=on`; migration 021 keeps replay out of the outbox.
Old pending deliveries are cancelled and old unfanned outbox rows suppressed.

The completed refresh and verification artifacts are under
`evaluation/private/model_refresh/binary_severity_97fa041d566846fa9dd62ce5eb80cd27/`.
Private environment backups contain credentials and must not be shared.

## Push burst control

The existing sender retains route/station, severity, opt-out and expiry checks.
It defers a device's next notification until five minutes after its latest APNs
acceptance and while another delivery is actively leased. A device-row lock plus
queue-row lock prevents simultaneous claims for that device. Deferred reports stay
in the queue and are sent only while still valid; cooldown does not extend expiry.
`idle` may therefore mean pending notifications are currently deferred.

This is not semantic merging of different tweets. Canonical-source identity avoids
repeat events for the same source; different source URLs can still describe the
same incident. APNs delivery is still at-least-once/best-effort, and already displayed
iPhone banners cannot be recalled by this backend refresh.

Verification includes supplied-reference inference equivalence, invalid inputs,
negative-stage short-circuit, checksum failures, worker raw-input/label mapping,
historical replay separation, API contracts, full regression suite and read-only
production integrity checks. Exported training/test metrics are not newly validated
accuracy claims and should not be compared to older models with different splits.
