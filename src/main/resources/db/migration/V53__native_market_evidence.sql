-- IPC v3 shadow custody. No change to live projections or legacy IDs.
CREATE TABLE native_market_evidence (
    delivery_id text PRIMARY KEY,
    evidence jsonb NOT NULL,
    topic text NOT NULL,
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    kafka_offset bigint NOT NULL CHECK (kafka_offset >= 0),
    known_seconds bigint NOT NULL,
    known_nanos integer NOT NULL CHECK (known_nanos BETWEEN 0 AND 999999999),
    CHECK (evidence ->> 'delivery' IS NOT NULL AND evidence ->> 'delivery' = delivery_id),
    UNIQUE (topic, partition_id, kafka_offset)
);
