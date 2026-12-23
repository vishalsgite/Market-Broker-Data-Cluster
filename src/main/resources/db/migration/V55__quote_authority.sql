-- An empty table on upgrade is deliberate. Never bless an old Redis value.
-- The sequence is outside transaction rollback so a late command cannot share
-- a destination ordering coordinate with its replacement.
CREATE SEQUENCE gateway_quote_revision AS bigint NO CYCLE;
CREATE TABLE gateway_quote_head (
    instrument_token bigint PRIMARY KEY,
    generation bigint NOT NULL REFERENCES gateway_execution(generation) CHECK (generation > 0),
    revision bigint NOT NULL UNIQUE CHECK (revision > 0),
    payload bytea NOT NULL CHECK (octet_length(payload) > 0),
    valid_until timestamptz NOT NULL
);
CREATE INDEX gateway_quote_expiry ON gateway_quote_head(valid_until);
