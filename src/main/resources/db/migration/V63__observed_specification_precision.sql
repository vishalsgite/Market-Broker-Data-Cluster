-- Keep the V41 microsecond key and its uniqueness. New boundaries are
-- rounded UP for legacy SQL readers. Exact instants add the signed delta.
-- Existing records retain exactly their stored precision.
ALTER TABLE instrument_contract_spec_versions
    ADD COLUMN start_delta_ns smallint NOT NULL DEFAULT 0 CHECK (start_delta_ns BETWEEN -999 AND 0),
    ADD COLUMN end_delta_ns smallint NOT NULL DEFAULT 0 CHECK (end_delta_ns BETWEEN -999 AND 0),
    ADD CONSTRAINT spec_end_delta_requires_end CHECK (effective_to IS NOT NULL OR end_delta_ns=0),
    ADD CONSTRAINT spec_delta_shared_start CHECK (start_delta_ns=0 OR source_observed_at=effective_from);
