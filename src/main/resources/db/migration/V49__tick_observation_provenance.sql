-- Optional evidence. Legacy rows have no known timestamp classification. Never infer or backfill it.
ALTER TABLE IF EXISTS market_ticks ADD COLUMN observation_provenance JSONB;
