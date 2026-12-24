-- Dhan is a separate acquisition contract. No Kite tick, candle or cache writes.
CREATE TABLE dhan_acquisition (
    admission bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    delivery text UNIQUE NOT NULL,
    gateway bigint NOT NULL,
    master uuid NOT NULL,
    source_id uuid NOT NULL,
    product text NOT NULL,
    canonical uuid,
    received_at timestamptz NOT NULL,
    last_trade timestamptz,
    price numeric,
    evidence jsonb NOT NULL,
    original bytea,
    topic text,
    acknowledged_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX dhan_outgoing ON dhan_acquisition(admission) WHERE topic IS NOT NULL AND acknowledged_at IS NULL;
CREATE INDEX dhan_history ON dhan_acquisition(canonical,product,admission DESC);
CREATE INDEX dhan_observed_minute ON dhan_acquisition(master,canonical,last_trade) WHERE price IS NOT NULL;

-- A replacement owner must also observe the previous request reservation.
CREATE TABLE dhan_request_slot (
    family text PRIMARY KEY,
    next_request timestamptz NOT NULL
);

-- The input clock is LTT, not exchange time. These diagnostic snapshots cannot attest
-- trade multiplicity, volume increments, exchange coverage or original availability.
CREATE VIEW dhan_observed_minutes AS
SELECT gateway,master,canonical,date_trunc('minute',last_trade) AS bucket_start,
       (array_agg(price ORDER BY last_trade,admission))[1] AS open,
       max(price) AS high,min(price) AS low,
       (array_agg(price ORDER BY last_trade DESC,admission DESC))[1] AS close,
       count(*) AS snapshots, false AS analytics_eligible
FROM dhan_acquisition
WHERE price IS NOT NULL AND last_trade IS NOT NULL
  AND (last_trade AT TIME ZONE 'Asia/Kolkata')::date = (received_at AT TIME ZONE 'Asia/Kolkata')::date
GROUP BY gateway,master,canonical,date_trunc('minute',last_trade);
