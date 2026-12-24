-- Append-only evidence. V54 remains the execution witness when even this ledger
-- is unavailable. No inference or backfill from existing candles or final prices.
CREATE TABLE candle_coverage_evidence (
    evidence_id uuid PRIMARY KEY,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    reason text NOT NULL CHECK (reason IN
        ('ADMISSION_REFUSED','TRANSPORT_INTERRUPTED','APPLICATION_INTERRUPTED',
         'MAPPING_MISSING','OBSERVATION_MISSING','QUARANTINED','PARTIAL_RECOVERY',
         'REDUCED_RESOLUTION','LOCAL_INVENTORY')),
    provider text CHECK (provider IS NULL OR btrim(provider) <> ''),
    canonical_id uuid,
    instrument_token bigint CHECK (instrument_token > 0),
    starts_at timestamptz,
    ends_at timestamptz,
    gateway_owner uuid REFERENCES gateway_execution(owner_id),
    missing_delivery text,
    inventory jsonb,
    CHECK ((starts_at IS NULL) = (ends_at IS NULL)),
    CHECK (starts_at IS NULL OR starts_at < ends_at),
    CHECK (starts_at IS NOT NULL OR gateway_owner IS NOT NULL),
    CHECK ((reason = 'LOCAL_INVENTORY') = (inventory IS NOT NULL)),
    CHECK (inventory IS NULL OR (provider IS NOT NULL AND canonical_id IS NOT NULL
        AND instrument_token IS NOT NULL AND gateway_owner IS NOT NULL AND starts_at IS NOT NULL
        AND ends_at = starts_at + interval '1 minute' AND starts_at = date_trunc('minute',starts_at)
        AND recorded_at >= ends_at AND missing_delivery IS NULL AND jsonb_typeof(inventory) = 'object'))
);
CREATE INDEX candle_coverage_scope ON candle_coverage_evidence(canonical_id,starts_at,ends_at);
CREATE INDEX candle_coverage_execution ON candle_coverage_evidence(gateway_owner);
CREATE UNIQUE INDEX candle_coverage_revision ON candle_coverage_evidence
    (provider, canonical_id, instrument_token, starts_at, (inventory->>'recordId'))
    WHERE inventory IS NOT NULL;

CREATE FUNCTION prevent_candle_coverage_rewrite() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Retain original coverage evidence. Append a new observation or recovery receipt.';
END;
$$;
CREATE TRIGGER immutable_candle_coverage
    BEFORE UPDATE OR DELETE ON candle_coverage_evidence
    FOR EACH ROW EXECUTE FUNCTION prevent_candle_coverage_rewrite();
