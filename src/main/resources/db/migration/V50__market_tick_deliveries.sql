DO $$ BEGIN
IF to_regclass('market_ticks') IS NOT NULL THEN
-- Global delivery uniqueness cannot be enforced by a time-partitioned unique index.
-- Keep market_ticks as a lossy legacy projection and the extension as a regular table.
CREATE TABLE market_tick_deliveries (
    LIKE market_ticks INCLUDING DEFAULTS,
    delivery_id text PRIMARY KEY
);
CREATE INDEX delivery_token_window ON market_tick_deliveries (instrument_token, time, system_ingress_time);
CREATE INDEX delivery_archive_window ON market_tick_deliveries (time);

CREATE VIEW market_tick_observations AS
    SELECT t.*, NULL::text AS delivery_id FROM market_ticks t
    WHERE observation_provenance #>> '{wire,delivery}' IS NULL
    UNION ALL SELECT * FROM market_tick_deliveries;
END IF;
END $$;
