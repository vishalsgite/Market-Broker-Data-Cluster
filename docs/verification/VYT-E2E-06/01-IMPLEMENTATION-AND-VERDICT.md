# VYT-E2E-06 | Historical identity and Dhan recovery

**PASS for the tested offline changes. PARTIAL for market history and production use.** This work qualifies a fixed chart request against recorded evidence. Missing evidence withholds the request. No broker was contacted, no production migration ran and no provider preference changed.

[Reviewed DHAN-03 publication](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/2d3fe622ddcb4a39cdb8af242afef37ac83309ba) was clean and even with origin/main before editing. [Implementation](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/98be803fbac000eb2edd05579bba3e8832df9ed9) includes production, additive migrations and permanent tests. The containing commit is the separate evidence publication.

## What changed

| Path | Previous exposure | New decision |
|---|---|---|
| DhanGateway, DhanStore | Download failure consumed the refresh and retired a working roster. An ambiguous subscription send also cleared the only roster. | Prepare under one owner-fenced transaction after download. Preserve a valid session through a rolled-back candidate. Retire ambiguous state and schedule a bounded retry. |
| HistoricalContracts, CanonicalInstrumentMappingServiceImpl | A stable canonical UUID could span different lot and tick terms. The mutable catalog describes the latest terms. | V62 reads the applied V56 activation, the exact valid mapping version, the V16 completed run and matching exchange row. Reject gaps, overlaps, changed terms, revocation and post-expiry time. |
| DhanInstrumentMappingResolver, DatasetManifestService | V10 holds one row per local token. A chart key passed to the native mapping lookup could denote an unrelated index. | Explicit approval names both archived runs through the activation and Dhan run ID. A manifest uses chart coverage. Native keys remain separate. |
| KiteHistoricalClientImpl, DhanHistoricalClient | A provider request might name the new holder of an old chart key. | Check historical identity and the present holder before and after acquisition. The current holder can veto a request. It cannot supply the missing historical identity. |
| JdbcInstrumentContractSpecHistoryRepository | JDBC rounded the last nanosecond before changed terms into the next microsecond. | V63 stores new boundaries at the next representable SQL instant plus a signed residual. Single and batch reads compare both parts and the observation cutoff. |

## Time and identity

`HistoricalContracts.at` takes a local token, provider, half-open economic interval and inclusive evidence cutoff. A selection retains the version, activation, mapping version, snapshot run IDs, recording clocks, effective bounds, native chart key and approval reference. A new activation of the same master has its own authority. The Dhan observation and provider identifiers remain Dhan even when the local chart contract is equivalent to a Kite contract. Operational Dhan subscriptions use their native mappings independently.

The V56 applied time starts the local authority, subject to mapping validity. Expiry ends eligibility no later than the following IST midnight. The exchange calendar and subscription permits can restrict this further. V62 intersections never bridge an activation gap. Date, side and numeric strike come from the contract. Provider units are retained. No multiplication by lot, recomputation of prices, new continuous series or corporate-action adjustment is performed.

The source master creation record, snapshot recording window, mapping application and chart approval are different evidence. The new lookup describes the stored authority at a cutoff. It does not reconstruct the exact instant that a historical database transaction first became visible. HistoricalDataServiceImpl, JdbcHistoricalBackfillRepository and HistoricalArchiveEventPublisher recheck the requested period or individual bucket. QualifiedCandleReader also checks the mapping evidence cutoff. Existing candle coverage, ownership, custody and revision gates still apply.

See the [behavioral matrix](02-HISTORICAL-IDENTITY-AND-CONTRACT-MATRIX.csv), [execution results](03-RECOVERY-AND-REGRESSION-RESULTS.md) and [operator handoff](04-REMAINING-GAPS-AND-HANDOFF.md).
