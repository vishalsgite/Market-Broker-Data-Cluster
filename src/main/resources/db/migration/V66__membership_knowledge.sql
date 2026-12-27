-- Capture withdrawal knowledge separately from the first effective non-member date.
-- Historical closures have no trustworthy observation instant. Do not backfill it.
ALTER TABLE index_constituent_membership
    ADD COLUMN close_observed_at TIMESTAMPTZ,
    ALTER COLUMN ingestion_timestamp SET DEFAULT clock_timestamp();
