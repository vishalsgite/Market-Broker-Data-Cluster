-- V50 excludes identified projections. Copy only previously stranded evidence, never rewrite it.
-- Run before enabling writers, with older writers fenced. A conflict aborts the migration.
DO $$
DECLARE
    original record;
    origin jsonb;
    identity_key text;
BEGIN
    IF to_regclass('market_ticks') IS NULL THEN RETURN; END IF;
    IF to_regclass('market_tick_deliveries') IS NULL OR to_regclass('market_tick_observations') IS NULL THEN
        RAISE EXCEPTION 'Incomplete delivery registry installation';
    END IF;
    FOR original IN SELECT * FROM market_ticks
                    WHERE observation_provenance #>> '{wire,delivery}' IS NOT NULL
    LOOP
        origin := original.observation_provenance #> '{wire,delivery}';
        IF NOT COALESCE(
            origin->>'provider' ~ '^[A-Z][A-Z0-9_]{0,31}$'
            AND (origin->>'generation')::uuid IS NOT NULL
            AND (origin->>'frame')::bigint > 0
            AND (origin->>'packet')::integer >= 0
            AND (origin->>'packet')::integer = (original.observation_provenance #>> '{wire,packetIndex}')::integer
            AND (origin->>'component')::integer >= 0, false)
        THEN RAISE EXCEPTION 'Invalid legacy delivery coordinates'; END IF;
        identity_key := concat_ws(':','v1',origin->>'provider',(origin->>'generation')::uuid,
                    (origin->>'frame')::bigint,(origin->>'packet')::int,(origin->>'component')::int);
        INSERT INTO market_tick_deliveries SELECT m.*, identity_key FROM market_ticks m
            WHERE m.time=original.time AND m.instrument_token=original.instrument_token
                AND m.tick_id=original.tick_id
            ON CONFLICT (delivery_id) DO NOTHING;
        IF NOT EXISTS (SELECT FROM market_tick_deliveries d WHERE d.delivery_id=identity_key
                       AND to_jsonb(d) - 'delivery_id' = to_jsonb(original)) THEN
            RAISE EXCEPTION 'Conflicting legacy delivery evidence';
        END IF;
    END LOOP;
END $$;
