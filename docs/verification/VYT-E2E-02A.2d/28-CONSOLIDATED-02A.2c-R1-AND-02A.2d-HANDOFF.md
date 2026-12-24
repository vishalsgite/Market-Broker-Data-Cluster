# Combined historical and acquisition review

The historical correction was implemented at [6396af0](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/6396af07b2a766e397fc5a03e00f121cb80dfebe) and verified from [39a88dc](https://github.com/vishalsgite/Market-Broker-Data-Cluster/tree/39a88dc0739cd8d878f83fd5653d776f97a139c4/docs/verification/VYT-E2E-02A.2c-R1). That publication is the exact base of the two commits for this package. Use implementation.txt for the second implementation and the containing commit for the second evidence package. Run each verifier at its own evidence revision.

| Area | Decision | Evidence and boundary |
| --- | --- | --- |
| Completed candles and future knowledge | PASS for verified origins | The old 10:00:01 assertion on a 10:01 close is invalid. The independent delayed fixture first gives 100 at 10:01:02.123456789 IST. Revisions give 102 at 10:05 and 101 at 10:10. Unknown original availability remains unknown. |
| Archive ownership | PASS for the PostgreSQL protocol | V59 generations fence completion and renewal. Superseded reports cannot reopen published work. Drain all older dispatchers. In-flight sends and physical retries remain possible. |
| Iceberg conflict handling | PASS in the local catalog | All 15 conflicts rejected. Same-key financial, clock or origin conflicts cannot resolve by arrival order. Physical append records remain evidence. |
| Logical delivery and duplicate effects | PASS at the selected boundaries | Eight Kafka messages led to seven lake records and one invalid record. Five valid copies represent three revisions. Two conflicting rows are withheld. The valid query returns 101 once. |
| Historical replay | PASS on synthetic revisions | Both assignments exercised 10,000 submissions, 7,500 revisions and 2,500 retries. The 22-field ledger matched across runs. |
| Live acquisition | PARTIAL | Controlled native admission and Java decoding passed. Unobserved transport and pre-admission data can be unavailable. |
| Durable admission and recovery | PARTIAL | Only sealed, validated local evidence is replayable on the native route. The queue and the Java ring can hold volatile data. Process kills do not qualify power loss. |
| KI-87 | PARTIAL | The successor must establish a complete baseline after expiry. A lost unrecorded observation can still have an unknown clock and content. |
| Original 236 and separate three | BLOCKED | One historical interval has no confirmations. Three volatile items lack proof of durable admission. Later successful tests do not change those histories. |
| Restart and reconnect | PARTIAL | Tested interruption, socket fencing and bounded recovery. Real provider replay and cross-host takeover remain unverified. |
| Financial fields | PASS within the fixture | 10,000 packet rows matched including zero, absence and depth evidence. No inference to missing provider history. |
| Candle effects | PASS for computation, BLOCKED for complete source quality | Correction to high 105 appears once despite redelivery. No general per-bucket coverage certificate. |
| Operational health | PARTIAL | Sticky evidence exposes local gaps. UNKNOWN is never proof of full coverage. |
| Production readiness | BLOCKED | Correctness and live qualification still require independent evidence. |

## Cumulative regression and remaining Service 1 work

The reviewed starting inventory was 1,521. The historical package added 13 occurrences and documented one replacement. It retained 122 verified Rust occurrences on identical inputs. This package reran all three modules and added 12 Java occurrences. The current 1,546 are a cumulative inventory. Do not add test totals from successive builds.

* **Implemented and locally tested**. Completed-candle guards, claim fencing, conflict checks, quote successor and failure ordering, explicit overflow and connection uncertainty, refusal identity accounting.
* **Partially qualified**. Custody before durable acceptance, coverage propagation, cross-generation recovery, authoritative reads in the presence of transport retries, owner replacement and native shadow delivery. Keep investigating KI-87 and KI-98 without inferring missing financial values.
* **Unverified or blocked**. Historical availability of legacy records, original failed receipts, lost volatile evidence, independent hosts, physical storage interruption, disaster restore and external object storage. Preserve G04, G16, G24, G25 and open KI-69 through KI-75 decisions.
* **Requires separately authorized controlled live testing**. Provider continuity, broker history, entitlements, actual session behavior and complete DhanHQ Pro capability. Keep the NIFTY profile, disabled BANKNIFTY selection and existing provider gates.

The operational procedure is in report 21. The implementation is ready for independent review only. No roadmap transition or activation is implied.
