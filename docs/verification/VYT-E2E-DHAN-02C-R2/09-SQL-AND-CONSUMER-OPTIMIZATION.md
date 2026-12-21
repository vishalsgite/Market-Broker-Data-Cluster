# Poll-level atomicity

The listener reads committed records, disables auto commit and synchronously commits offsets at the batch boundary. A poll is bounded by the configured batch and a 256-record SQL ceiling. Singletons retain the original path. Larger polls validate every packet first. An insert with RETURNING identifies new deliveries. A set-based comparison joins every occurrence, including repeats, to stored JSONB. Conflicts roll back the transaction. No JDBC batch count is taken as proof.

For new packets project with original economic authority and the assigned availability. ObservationJournal.appendNewShadow requires a live transaction, locks exact scope hash keys in order, rechecks each latest known-at at READ COMMITTED and rejects regression. Up to two typed components per record are inserted with identity reconciliation before evidence and typed journal commit together. Replays preserve original visibility. A consumer failure stops the container rather than jumping offsets. PostgreSQL lock contention can still trigger retries and requires supervision.

No change to the live tick store or V50 through V53. The two rewrite settings are regression controls. New multi-row writes do not use driver batch rewriting. Known-at remains the observed application time inside the transaction. This is not proof of external visibility at that instant.
