-- Source-link idempotency. No collector writes, historical merges or deletions.
BEGIN;
SET LOCAL ROLE mooby_nlp_owner_dev;

CREATE FUNCTION nlp.canonical_post_url(url text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
SET search_path=pg_catalog AS $$
    SELECT CASE WHEN url ~* '^https://(www\.|mobile\.|m\.)?(x\.com|twitter\.com)/(?:[^/?#]+/status|i/web/status|i/status)/[0-9]+(?:[/?#].*)?$'
      THEN 'https://x.com/i/status/' || substring(url FROM '(?i)/status/([0-9]+)')
      ELSE split_part(url,'#',1) END
$$;
REVOKE ALL ON FUNCTION nlp.canonical_post_url(text) FROM PUBLIC;
CREATE INDEX event_sources_canonical_post_url_idx
    ON nlp.event_sources(nlp.canonical_post_url(canonical_url));

CREATE FUNCTION nlp.resolve_source_event(source_url text)
RETURNS TABLE(event_id uuid,event_version integer,signature jsonb,
              freshness_anchor timestamptz,verification_status text,publication_status text)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE selected_event uuid;
BEGIN
    -- Held to the end of the publication transaction, including evidence/outbox.
    PERFORM pg_advisory_xact_lock(hashtextextended(nlp.canonical_post_url(source_url),0));
    SELECT s.event_id INTO selected_event
      FROM nlp.event_sources s JOIN nlp.events e ON e.event_id=s.event_id
      WHERE nlp.canonical_post_url(s.canonical_url)=nlp.canonical_post_url(source_url)
      ORDER BY e.created_at,s.event_id LIMIT 1;
    RETURN QUERY
      SELECT v.event_id,v.event_version,
        jsonb_build_object('raw_text',v.original_text,'severity',v.severity,
          'event_kind',v.event_kind,'station_id',v.station_id,'line_id',v.line_id,
          'start_station_id',v.start_station_id,'end_station_id',v.end_station_id,
          'direction',v.direction,'path_id',v.path_id,'path_version',v.path_version),
        (SELECT COALESCE(first_v.event_at,first_v.freshness_anchor_at,first_v.first_seen_at)
           FROM nlp.event_versions first_v WHERE first_v.event_id=selected_event
           ORDER BY first_v.event_version LIMIT 1),
        v.verification_status,v.publication_status
      FROM nlp.event_versions v WHERE v.event_id=selected_event
      ORDER BY v.event_version DESC LIMIT 1;
END;
$$;
REVOKE ALL ON FUNCTION nlp.resolve_source_event(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION nlp.resolve_source_event(text) TO mooby_nlp_worker_dev;
GRANT EXECUTE ON FUNCTION nlp.canonical_post_url(text) TO mooby_nlp_worker_dev;
GRANT INSERT (freshness_anchor_at) ON nlp.event_versions TO mooby_nlp_worker_dev;
COMMIT;
