-- Independent adapter inputs. No price requirement, no projection into legacy trade ticks.
CREATE TABLE typed_market_observations (
    delivery_id text PRIMARY KEY,
    scope jsonb NOT NULL,
    known_seconds bigint NOT NULL,
    known_nanos integer NOT NULL CHECK (known_nanos BETWEEN 0 AND 999999999),
    admission bigint GENERATED ALWAYS AS IDENTITY,
    evidence jsonb NOT NULL CHECK (jsonb_typeof(evidence) = 'object')
);
CREATE INDEX typed_market_cut ON typed_market_observations(scope, known_seconds, known_nanos, admission);
