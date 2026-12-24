-- Extra acquisitions of one equivalent event preserve their own source evidence.
-- Only the original V38 row can be dispatched. Existing rows remain untouched.
CREATE TABLE historical_archive_origin (
    logical_event_id uuid NOT NULL,
    source_job_id uuid NOT NULL,
    source_chunk_id uuid NOT NULL,
    record_id uuid NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (logical_event_id,source_job_id,source_chunk_id)
);
CREATE INDEX historical_archive_origin_job ON historical_archive_origin(source_job_id,logical_event_id);

-- Independent quarantine. The caller's transaction may itself roll back.
CREATE TABLE historical_archive_conflict (
    conflict_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    logical_event_id uuid NOT NULL,
    original jsonb NOT NULL,
    rejected jsonb NOT NULL,
    detected_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX historical_archive_conflict_key ON historical_archive_conflict(logical_event_id);

CREATE INDEX historical_archive_revisions ON historical_archive_outbox
    (canonical_instrument_id, provider, timeframe, bucket_start_time, revision);
