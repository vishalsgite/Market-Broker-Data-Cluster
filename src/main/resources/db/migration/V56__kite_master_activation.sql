-- Every switch, including rollback, is a new decision. The original master
-- rows and activated_at retain their existing first-activation semantics.
CREATE TABLE kite_master_activation (
    activation bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    version_id uuid NOT NULL REFERENCES instrument_master_versions(version_id),
    requested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    retired_at timestamptz,
    mapped_at timestamptz,
    applied_at timestamptz,
    run_id uuid UNIQUE REFERENCES instrument_master_snapshot_runs(run_id),
    entries integer,
    failures integer NOT NULL DEFAULT 0,
    last_failure text,
    CHECK (mapped_at IS NULL OR (run_id IS NOT NULL AND entries > 0)),
    CHECK (applied_at IS NULL OR (mapped_at IS NOT NULL AND applied_at >= mapped_at)),
    CHECK (mapped_at IS NULL OR mapped_at >= requested_at),
    CHECK (retired_at IS NULL OR retired_at >= coalesce(applied_at, mapped_at, requested_at))
);
CREATE UNIQUE INDEX kite_single_activation ON kite_master_activation ((true)) WHERE retired_at IS NULL;
CREATE INDEX kite_activation_history ON kite_master_activation(version_id, requested_at);
CREATE TABLE kite_activation_binding (
    activation bigint REFERENCES kite_master_activation(activation),
    instrument_token bigint NOT NULL,
    canonical_instrument_id uuid NOT NULL REFERENCES canonical_instruments(canonical_instrument_id),
    mapping_version bigint NOT NULL,
    PRIMARY KEY(activation, instrument_token)
);
ALTER TABLE gateway_quote_head ADD COLUMN kite_activation bigint REFERENCES kite_master_activation(activation);

-- The raw-token head may have been replaced by an unrelated contract since
-- this canonical instrument was last quoted. Never copy prior fields across
-- a rebind. Keep just the unexpired ordering bounds, with nanosecond precision.
CREATE TABLE kite_quote_clock (
    canonical_instrument_id uuid PRIMARY KEY REFERENCES canonical_instruments(canonical_instrument_id),
    receipt_ns numeric(29,0) NOT NULL,
    exchange_floor_ns numeric(29,0),
    valid_until timestamptz NOT NULL,
    CHECK (exchange_floor_ns IS NULL OR exchange_floor_ns<=receipt_ns)
);

-- A populated upgrade cannot certify old mapping freshness from an ACTIVE flag.
-- Multiple incumbents violate the unique index and abort the migration.
INSERT INTO kite_master_activation(version_id)
SELECT version_id FROM instrument_master_versions WHERE status='ACTIVE';

CREATE FUNCTION kite_record_activation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' AND OLD.status='ACTIVE' AND NEW.status<>'ACTIVE' THEN
        UPDATE kite_master_activation SET retired_at=clock_timestamp()
        WHERE retired_at IS NULL AND version_id=OLD.version_id;
        IF NOT FOUND THEN RAISE EXCEPTION 'No matching master activation'; END IF;
    END IF;
    IF NEW.status='ACTIVE' AND (TG_OP='INSERT' OR OLD.status<>'ACTIVE') THEN
        INSERT INTO kite_master_activation(version_id) VALUES (NEW.version_id);
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER kite_record_activation AFTER INSERT OR UPDATE OF status ON instrument_master_versions
    FOR EACH ROW EXECUTE FUNCTION kite_record_activation();
