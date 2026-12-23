# Consumer eligibility

| Consumer | Required proof | Handling |
|---|---|---|
| In-memory instrument resolver | Locally validated reference version | Supplies reference attributes. The scheduled reload detects an externally switched master. Its presence alone grants no live eligibility. |
| AdaptiveSubscriptionSelectionEngine | Active qualified version matching the resolver | Evaluation fails closed while the roster is incomplete. The existing restricted universe also requires point-in-time identity. No already-open broker session was tested. |
| MarketDataNormalizationServiceImpl | Receipt-window instrument, matching local view, qualified live binding | Select reference data before scaling. Unavailable identity takes the existing quality rejection and quarantine path. The original token-change sanity protection remains. |
| PersistenceEventListener and publishing | Matching provider delivery, wire master and receipt within an evidenced decision | Preserve custody separately from eligibility. A miss yields absent canonical metadata. A known earlier tick can use its original binding. This does not authorize publishing it as a current quote. |
| Candle write, publish, correction and historical sweep | Committed identity if carried, otherwise one eligible interval for the requested bucket or day | A missing or split window cannot acquire today's canonical UUID. A stale partition can remain pending. Continuous coverage and a historical archive are separate checks. |
| RedisQuoteCacheWriter | SQL gateway pin plus activation and provider row locks, same master, canonical, venue, segment, receipt, alias proofs and revision | The activation trigger waits for a competing publication. Mismatched or stale queued work cannot commit a new receipt. On verified rebind, start without cross-contract prior fields. Old physical keys may survive until expiry. |
| Rust mirror | Current process incarnation, full matching activation and sync version, acknowledged entry count and mapper readback | Refreshes are serialized. A failed or rejected response clears readiness. A rejected base requires a full snapshot. Pinned native settings also require the correct master, version and canonical pairs. |
| Observability | KiteMappingAuthority health plus applicable gateway, provider and native checks | Pending, failed and unavailable states cannot prove completeness. Roster readiness says nothing about provider coverage or commercial readiness. |

An IPC restart can invalidate a progress report. A late response for the old connection cannot call confirmMapping successfully for the successor. Manual readiness in standalone fixtures is disabled for a managed authority. DB pins protect quote mutation, not all external effects. Legacy contexts without activation infrastructure retain their historical behavior for the existing V55 regressions. The full application test checks actual authority injection.

The legacy index, option chain and search APIs expose reference data. They are not evidence that downstream consumers have synchronized. A normalized tick is never used here to infer missing provider observations.
