# 06 · HIS-30

## Operating boundary

All grants start empty. Keep `marketdata.review.enabled` and `marketdata.notice.enabled` false unless explicitly authorized. The former requires `marketdata.review.policy` identifying the approved provider preference and rule version. A changed policy invalidates an unapplied digest. The latter uses a durable Kafka template, `marketdata.notice.topic` (default `mbdc.market.notice.v1`), `interval-ms` and `timeout-ms` under the same prefix. Provision the topic, ACLs, replay retention and separate SQL principals before use. Use platform authentication, restrict review ingress to operators and isolate migration privileges.

1. Ordinary changed backfill retains the conflict. Use the historical outbox logical event as root. Inspect both original and rejected bytes and dated mapping. Use POST /api/v1/review/propose with the `ReviewStore.Proposal` fields. For HISTORY, bind the immutable conflict ID, proposed UUID, original root, predecessor (first time root), independent source amendment ID, provider, publication, receipt, canonical, token and bucket. Price, cumulative and OI overrides are forbidden.
2. Independently validate the source, grant, replacement data and both hashes. Only an externally authorized SQL login scoped to HISTORY and that source may record a disposition. That principal needs SELECT on the proposal and reviewer grant and INSERT on the verdict. No self-approval. Supply independently checked hash parameters, evidence reference and reason. Example parameterized statement

```sql
INSERT INTO market_verdict(id,action,original_hash,replacement_hash,evidence,reason)
VALUES (:proposal_id,:decision,:verified_original,:verified_candidate,:evidence_ref,:reason)
```

3. The database stamps actor and times. Pending has no verdict. REJECT cannot apply. POST /api/v1/review/apply/{id} revalidates approval, predecessor, policy, canonical, provider, contract, time, archive origin and financial bounds. A transaction serializes the root, appends one immutable revision and records the notice. Retry the same ID after ambiguity. A successor supersedes only its exact predecessor. WITHDRAW is a new linked invalidation without a bar.
4. GET /api/v1/review/{root}?cut=... returns the latest revision at or before the UTC cut, or the available original. Use outer revision UUID, sequence and availableAt for the reviewed archive. The embedded source bar retains its original producer metadata. Knowledge is recorded at apply in database microseconds, visible after commit. Keep actual Kafka and consumer availability independently. Fixed V38, rolling contracts, live corrections and pre-existing Iceberg snapshots retain their own identities. The new SQL review archive and topic are opt-in. A fixed archive reader alone cannot serve corrected research history. Consumers must invalidate dependent results, pin the policy and respect withdrawal.

## PostgreSQL checks

`MarketReviewTest.fixedNextDayCandidateRequiresScopedIndependentApprovalAndKeepsOriginal` retains 102 through one nanosecond before replacement availability. At availability it reads 99/112/88/105, volume 5,015 and OI 7. Reapplication returns the same version. A wrong canonical, self-approval and rival predecessor fail. Withdrawal remains separate from the original and the approved as-of cut. `AuthorityRace` submits 105 and 106 concurrently against the same 102, with one winner. `DeathProbe` uses a separate 105/1,045/77 control. Preserve provider-specific fields as supplied. No automatic approval, entitlement or independent correction of a vendor-only dataset follows from this result.
