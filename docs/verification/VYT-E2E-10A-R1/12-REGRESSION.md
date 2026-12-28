# 12 · Candidate inventory

| Execution | Fresh result | Scope |
|---|---:|---|
| MBDC clean verify | 1,493 / 1,493 in 233 suites | 45m20s. Both isolated gates and phase9.bss enabled. Zero failures, errors or skips. |
| BSS clean verify | 6 / 6 in 2 suites | Separate exact source copy of the read-only upstream. The packaged BSS runs again inside MBDC. |
| Historical controls | 10 / 10 | Separate executions listed in [11](11-SUPPLEMENTAL.md). |
| Retained Rust and Flink | 127 and 115 | Prior 10A results. The 101 source/build lines for these two subtrees match exactly. Their combined normalized manifest SHA-256 is 5edf19f2c0d98a1fcdfe3f4abe7d55cc19851e4b8b75328542be36761b9a20a5. Java native interoperability ran afresh. |

Reconciled the Surefire XML multiset of classname and name including occurrence counts against the intake result. All 1,485 prior Java occurrences ran, with zero removed, renamed away or newly disabled. The eight new occurrences are the four methods in ContractSessionsTest, the two in MarketReviewTest, InMemoryCandleAggregatorTest.haltLearnedBeforeWatermarkWithholdsPreviouslyOpenBucket and HybridSelectionTest.resumeDoesNotReadAStillFreshHaltedPacketOrRefreshItsTradeClock. The Surefire native stream warning includes a commons-logging discovery line. Process success and every result were checked independently. Earlier failed builds and focused reruns are separate, as described in [03](03-REPRODUCTION.md).

## Catalog interpretation

[10](10-REASSESSMENT.csv) keeps the 546 unique original IDs, priorities, expectations and historical dispositions. The original counts remain 512 PASS_OFFLINE, 28 SIMULATED_ONLY and 6 BLOCKED. For the 512 baseline passes, 356 rows have a matching freshly executed regression or probe. That label identifies a witness, without recertifying composite scenarios. The other 156 retain their original scope only. The 28 still need external confirmation. Three original blocks have a scoped offline implementation and direct new evidence. OPS-09, OPS-10 and OPS-11 remain consumer acceptance obligations in this upstream report.

The [additional cases](11-SUPPLEMENTAL.md) and packaged runs are separate from both the catalog and the Maven total. No fresh 546-case certification, downstream deployment, execution against licensed feeds or recovery of the earlier memory losses is claimed.
