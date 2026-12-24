-- A legacy count-based COMPLETE has no proof of coordinate coverage. Preserve
-- the original row until reconciliation and detect updates by older writers.
ALTER TABLE historical_coverage_ledger ADD COLUMN coordinates_checked_at TIMESTAMPTZ;
