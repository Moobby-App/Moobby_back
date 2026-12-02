-- Replay publication must not notify historical reports. No token/route changes.
BEGIN;
SET LOCAL ROLE mooby_nlp_owner_dev;
CREATE INDEX deliveries_recent_acceptance_idx
    ON notifications.deliveries(installation_id,accepted_at DESC)
    WHERE status='accepted';
CREATE OR REPLACE FUNCTION notifications.enqueue_published_event() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $enqueue$
BEGIN
    IF current_setting('mooby.suppress_push',true)='on' THEN
        RETURN NEW;
    END IF;
    IF NEW.verification_status='verified' AND NEW.publication_status='published' THEN
        INSERT INTO notifications.outbox(event_id,initial_event_version)
        VALUES(NEW.event_id,NEW.event_version) ON CONFLICT(event_id) DO NOTHING;
    END IF;
    RETURN NEW;
END;
$enqueue$;
COMMIT;
