# 15 · Upstream decision

Tested [implementation e906cf083fb27f5f7cb21bc56394be4dd3cc03f4](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/e906cf083fb27f5f7cb21bc56394be4dd3cc03f4). See the [source manifest recipe](02-BASELINE.md).

| Area | Verdict | Decision |
|---|---|---|
| Mixed sessions | PASS tested SQL and Java paths, PARTIAL across external routes | Separate normal 375 and 390 slot schedules, revised days and interruptions. Unknown terms, incomplete calendars and unqualified archival projections still require resolution. |
| TIME-14 | PASS offline | Synthetic trusted chronology and scoped financial exclusion. Real authorization pending. |
| HIS-30 | PASS offline | Linked 102 and 105 versions reproducible by knowledge time. Withdrawal is a further event. |
| BUS-11 | PASS offline | One reviewed financial revision across physical retries. No invalid raw replay, second trade or refreshed quote. Downstream use needs independent admission and deduplication. |
| REC-15 and REC-25 | PARTIAL | No unexplained post-custody loss in the checked runs. Pre-force uncertainty remains. No guarantee of complete provider transmission or power-loss tolerance. |
| Financial regression and packaged rehearsal | PASS offline | Exact assertions and populations in [12](12-REGRESSION.md) and [13](13-INTEGRATION.md). No observed wrong eligible value, duplicate effect or false completeness in these final fixtures. |
| Consumer handoff | PASS for starting isolated QFAE work | OPS-09/10/11 stay with the receiving services. No cross-service or platform acceptance by inference. |
| External activation | BLOCKED | Authoritative input, reviewer permissions, provider entitlements, archive consumers and operational qualification remain open. |

**Overall PARTIAL.** The engineering boundary supports independent downstream implementation and private integration. Production activation, real approval, historical incident closure and consumer sign-off are excluded.
