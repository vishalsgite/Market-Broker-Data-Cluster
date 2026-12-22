# Diagnostic containment

NativeSpool indexes singleton diagnostics by the existing generation and frame filename. Pending duplicate equality still compares the entire envelope. For an isolated identity, both an exact repeat and a different payload receive a negative disposition without another allocation. A new identity with the same malformed payload is independently quarantinable. Acquisition and serialized seal both check the fence. A concurrent pending duplicate never increments the broker acknowledgement counter.

A pre-existing R3 ready singleton beside its diagnostic is retained under a unique additional diagnostic before replay. A group intersecting a known isolated singleton identity is held whole. Damaged legacy groups keep their original envelope, including acknowledged good members, when the cursor reaches the end. A repeated damaged group can produce another diagnostic. Member-level global deduplication across diagnostic archives is outside this contract. A diagnostic filename collision uses a fresh destination under the exclusive local lock. This assumes no external writers operating outside the lock.

All diagnostics and abandoned writes consume file bytes and one capacity position per file. No automatic retention purge runs. At exhaustion stop new admissions, reconcile and archive offline, or increase the bounded capacity. Keep the sole owner stopped during operator intervention. Preserve hashes and the original authority. Remove nothing on the basis of filename alone. Do not feed diagnostics back as successful economic observations. Rename or read I/O failure leaves unresolved custody for retry. The lock and atomic moves assume the existing supported local filesystem.

Tests in RecoveryReviewTest cover repeated reopen, collision with original bytes preserved, full quota, partial legacy cursor, concurrent pending conflict and interrupted isolation.

## Regression found during R4

The first clean run exposed an issue with the new temporary nonce. A different filename could bypass an abandoned legacy writer for the same identity. SegmentReviewTest.forcedWriteFailureAndAbandonedTemporaryDoNotSignalCustody failed. The final constructor now reserves the leader encoded by both temporary formats without opening or overwriting them. RecoveryReviewTest.abandonedNonceReservesLeaderWithoutClosingOtherAdmissions verifies that a different identity can still progress. Other members in a truncated temporary cannot be known from its filename. Keep the entire coverage interval uncertain.
