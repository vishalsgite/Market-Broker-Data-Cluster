-- Drain all V58 dispatchers before upgrade. Old binaries do not fence completions.
-- Generation zero is reserved for pre-upgrade rows. Never reset on retry.
ALTER TABLE historical_archive_outbox
    ADD COLUMN claim_generation BIGINT NOT NULL DEFAULT 0 CHECK (claim_generation >= 0);
