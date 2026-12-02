from collections.abc import Mapping
from typing import Any
from uuid import uuid4

from psycopg import Connection
from psycopg.types.json import Jsonb

from mooby.worker.embedding import EventEmbedding
from mooby.worker.event_persistence import DraftEvent, persist_draft_event, prepare_publication

CLAIM_BATCH_SQL = """
WITH picked AS (
    SELECT source_snapshot_id, pipeline_version
    FROM nlp.processing_queue
    WHERE pipeline_version = %(pipeline_version)s
      AND (
          (status = 'queued' AND available_at <= clock_timestamp())
          OR
          (status = 'claimed' AND lease_until <= clock_timestamp())
      )
    ORDER BY available_at, created_at, source_snapshot_id
    FOR UPDATE SKIP LOCKED
    LIMIT %(batch_size)s
)
UPDATE nlp.processing_queue AS q
SET status = 'claimed',
    attempt_count = q.attempt_count + 1,
    claimed_at = clock_timestamp(),
    lease_until = clock_timestamp()
        + (%(lease_seconds)s * interval '1 second'),
    lease_owner = %(worker_id)s,
    updated_at = clock_timestamp()
FROM picked
WHERE q.source_snapshot_id = picked.source_snapshot_id
  AND q.pipeline_version = picked.pipeline_version
RETURNING
    q.source_snapshot_id,
    q.pipeline_version,
    q.attempt_count,
    q.claimed_at,
    q.lease_until,
    q.lease_owner;
"""

ENQUEUE_RECENT_SNAPSHOTS_SQL = """
WITH database_time AS (
    SELECT clock_timestamp() AS now_at
), candidates AS (
    SELECT s.id AS source_snapshot_id
    FROM collection.raw_snapshots AS s
    CROSS JOIN database_time AS t
    WHERE s.captured_at >= t.now_at - (%s * interval '1 second')
      AND s.captured_at <= t.now_at
      AND (%s::uuid IS NULL OR s.id = %s::uuid)
      AND NOT EXISTS (
          SELECT 1
          FROM nlp.processing_queue AS q
          WHERE q.source_snapshot_id = s.id
            AND q.pipeline_version = %s
      )
    ORDER BY s.captured_at DESC, s.id DESC
    LIMIT %s
)
INSERT INTO nlp.processing_queue (source_snapshot_id, pipeline_version)
SELECT source_snapshot_id, %s
FROM candidates
ON CONFLICT (source_snapshot_id, pipeline_version) DO NOTHING
RETURNING source_snapshot_id;
"""


def enqueue_recent_snapshots(
    conn: Connection[Any],
    *,
    pipeline_version: str,
    lookback_seconds: int = 3600,
    batch_size: int = 5,
    snapshot_id: str | None = None,
) -> list[str]:
    """Queue recent captured snapshots without waiting for a full batch."""
    if not pipeline_version.strip():
        raise ValueError("pipeline_version must not be empty")
    if lookback_seconds < 1 or batch_size < 1 or batch_size > 100:
        raise ValueError("lookback_seconds or batch_size is outside the allowed range")

    with conn.transaction():
        rows = conn.execute(
            ENQUEUE_RECENT_SNAPSHOTS_SQL,
            (
                lookback_seconds,
                snapshot_id,
                snapshot_id,
                pipeline_version,
                batch_size,
                pipeline_version,
            ),
        ).fetchall()
    return [
        str(row["source_snapshot_id"] if isinstance(row, Mapping) else row[0])
        for row in rows
    ]


def claim_batch(
    conn: Connection[Any],
    *,
    pipeline_version: str,
    worker_id: str,
    batch_size: int = 1,
    lease_seconds: int = 60,
) -> list[dict[str, Any]]:
    if not pipeline_version.strip():
        raise ValueError("pipeline_version must not be empty")
    if not worker_id.strip():
        raise ValueError("worker_id must not be empty")
    if batch_size < 1 or lease_seconds < 1:
        raise ValueError("batch_size and lease_seconds must be positive")

    with conn.transaction():
        cursor = conn.execute(
            CLAIM_BATCH_SQL,
            {
                "pipeline_version": pipeline_version,
                "worker_id": worker_id,
                "batch_size": batch_size,
                "lease_seconds": lease_seconds,
            },
        )
        rows = cursor.fetchall()
        columns = [column.name for column in cursor.description]

    return [
        dict(row) if isinstance(row, Mapping) else dict(zip(columns, row, strict=True))
        for row in rows
    ]


def finish_attempt(
    conn: Connection[Any],
    item: dict[str, Any],
    *,
    worker_id: str,
    result_status: str,
    code_version: str,
    rules_version: str,
    source_digest: str,
    max_attempts: int,
    retry_after_seconds: int | None = None,
    classifier_model_version: str | None = None,
    classifier_model_digest: str | None = None,
    embedding_model_version: str | None = None,
    embedding_model_digest: str | None = None,
    result_metadata: dict[str, Any] | None = None,
    reason_code: str | None = None,
    note_detail: dict[str, Any] | None = None,
    draft_event: DraftEvent | None = None,
    event_embedding: EventEmbedding | None = None,
) -> str:
    """Finish a claimed attempt and publish only its accepted valid draft.

    A succeeded classification without a draft updates audit/queue state only.
    Publication, provenance, evidence, run, and queue writes share a transaction;
    no separate verifier or correlation job is needed for a new accepted event.
    """
    queue_status_by_result = {
        "succeeded": "succeeded",
        "skipped": "skipped",
        "policy_rejection": "rejected",
        "format_failure": "failed",
        "error": "failed",
    }
    note_type_by_result = {
        "skipped": "skip",
        "policy_rejection": "policy_rejection",
        "format_failure": "format_failure",
        "error": "error",
    }

    if result_status not in queue_status_by_result:
        raise ValueError(f"Unsupported result_status: {result_status}")

    attempt_no = item["attempt_count"]
    if attempt_no < 1:
        raise ValueError("Claimed item must have attempt_count >= 1")
    if max_attempts < 1:
        raise ValueError("max_attempts must be positive")

    retry = (
        result_status == "error"
        and retry_after_seconds is not None
        and attempt_no < max_attempts
    )
    if retry and retry_after_seconds <= 0:
        raise ValueError("retry_after_seconds must be positive")

    queue_status = "queued" if retry else queue_status_by_result[result_status]
    note_type = note_type_by_result.get(result_status)

    if note_type is not None and not (reason_code or "").strip():
        raise ValueError(f"{result_status} requires a reason_code")
    if (draft_event is None) != (event_embedding is None):
        raise ValueError("publication requires both accepted draft and embedding")
    if event_embedding is not None:
        event_embedding.validate()
        if (embedding_model_version != event_embedding.model_version
            or embedding_model_digest != event_embedding.model_digest):
            raise ValueError("embedding provenance does not match processing run")
    if draft_event is not None:
        if result_status != "succeeded":
            raise ValueError("draft events may only be persisted for succeeded attempts")
        if (
            str(draft_event.source_snapshot_id) != str(item["source_snapshot_id"])
            or draft_event.pipeline_version != item["pipeline_version"]
        ):
            raise ValueError("draft event identity does not match claimed item")

    run_id = uuid4()
    source_snapshot_id = item["source_snapshot_id"]
    pipeline_version = item["pipeline_version"]

    with conn.transaction():
        claimed = conn.execute(
            """
            UPDATE nlp.processing_queue
            SET status = %s,
                available_at = CASE
                    WHEN %s THEN clock_timestamp()
                        + (%s * interval '1 second')
                    ELSE available_at
                END,
                claimed_at = NULL,
                lease_until = NULL,
                lease_owner = NULL,
                updated_at = clock_timestamp()
            WHERE source_snapshot_id = %s
              AND pipeline_version = %s
              AND status = 'claimed'
              AND lease_owner = %s
              AND lease_until > clock_timestamp()
            RETURNING source_snapshot_id
            """,
            (
                queue_status,
                retry,
                retry_after_seconds or 0,
                source_snapshot_id,
                pipeline_version,
                worker_id,
            ),
        ).fetchone()

        if claimed is None:
            raise RuntimeError("Lease expired or this worker no longer owns the item")

        publication_plan = None
        if draft_event is not None:
            publication_plan = prepare_publication(conn, draft_event)
            result_metadata = dict(result_metadata or {})
            result_metadata['source_identity_resolution'] = {
                'event_id': str(publication_plan.draft.event_id),
                'event_version': publication_plan.version,
                'new_event_version': publication_plan.create_version,
                'method': 'canonical-source-url-v1',
            }
            result_metadata['event_draft_persistence'] = {
                **result_metadata.get('event_draft_persistence', {}),
                'event_id': str(publication_plan.draft.event_id),
            }

        conn.execute(
            """
            INSERT INTO nlp.processing_runs (
                run_id,
                source_snapshot_id,
                pipeline_version,
                attempt_no,
                result_status,
                code_version,
                rules_version,
                classifier_model_version,
                embedding_model_version,
                source_digest,
                started_at,
                finished_at,
                result_metadata,
                classifier_model_digest,
                embedding_model_digest
            )
            VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                clock_timestamp(), %s, %s, %s
            )
            """,
            (
                run_id,
                source_snapshot_id,
                pipeline_version,
                attempt_no,
                result_status,
                code_version,
                rules_version,
                classifier_model_version,
                embedding_model_version,
                source_digest,
                item["claimed_at"],
                Jsonb(result_metadata or {}),
                classifier_model_digest,
                embedding_model_digest,
            ),
        )

        if draft_event is not None:
            persist_draft_event(conn, draft=draft_event, run_id=run_id,
                                embedding=event_embedding, plan=publication_plan)

        if note_type is not None:
            conn.execute(
                """
                INSERT INTO nlp.processing_notes (
                    note_id,
                    run_id,
                    source_snapshot_id,
                    pipeline_version,
                    note_type,
                    reason_code,
                    detail
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    uuid4(),
                    run_id,
                    source_snapshot_id,
                    pipeline_version,
                    note_type,
                    reason_code,
                    Jsonb(note_detail or {}),
                ),
            )

    return str(run_id)
