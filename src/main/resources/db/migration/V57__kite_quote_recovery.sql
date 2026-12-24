-- Derived state only. Never infer a missing tick, volume or original knowledge.
-- One aggregate per affected canonical identity. No expiry-based clearance.
CREATE TABLE kite_quote_recovery (
    canonical_instrument_id uuid PRIMARY KEY REFERENCES canonical_instruments,
    failed_token bigint NOT NULL,
    failed_activation bigint NOT NULL REFERENCES kite_master_activation,
    gateway_generation bigint NOT NULL REFERENCES gateway_execution,
    source_generation uuid NOT NULL,
    frame bigint NOT NULL,
    packet integer NOT NULL,
    component integer NOT NULL,
    first_seen timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_seen timestamptz NOT NULL DEFAULT clock_timestamp(),
    receipt_ns numeric(29,0) NOT NULL,
    exchange_floor_ns numeric(29,0),
    incidents bigint NOT NULL DEFAULT 1,
    reason text NOT NULL,
    repaired_revision bigint,
    repaired_at timestamptz,
    CHECK ((repaired_at IS NULL) = (repaired_revision IS NULL))
);
CREATE INDEX kite_quote_unresolved ON kite_quote_recovery (failed_token) WHERE repaired_at IS NULL;
