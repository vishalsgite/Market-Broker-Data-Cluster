# Acquisition coverage and analytical eligibility

## Where the problem arose

The initial bridge sent a seed plus five in-minute deliveries. Kafka committed offset 6, PostgreSQL held six unique deliveries and the gateway reported UNRESOLVED. The archive supplied high 105, close 104 and the SQL candle counted five contributions. Sending the omitted 115 twice produced one correction. The archive selector answered a revision and time question correctly. It had received no acquisition completeness evidence. The former interface offered no per-candle way to distinguish those facts. See [baseline bridge](logs/baseBridge.txt).

## From the socket to the read

| Boundary | Evidence and limitation |
| --- | --- |
| Java socket and ReceivedFrameSink | Fragment ownership and delivery interruption remain connection concerns. The Java ingress ring reports an unsliced refusal or corrupt input to LiveGatewayOwnership. Unknown contents acquire no token, count or price. |
| Normalization and TickCustody | Delivery identity precedes financial processing. CaptureInterruption records identifiable admission refusals, failed qualification or unresolved custody using provider, token and delivery when possible. Genuine wire time narrows the exception to a minute. Otherwise keep execution scope. A failed detail write latches coarser uncertainty. No loss count follows from an ambiguous outcome. |
| Native shadow | NativeSpool and CoverageEpoch retain their own confirmation and gap semantics. ObservationJournal and typed evidence track replay. Sampled local backlog and quarantine remain gateway concerns. No local eligibility certificate is minted from shadow evidence or spool drain. |
| Execution | V54 is the coarse execution witness. The normal ownership sample persists sticky causes once per owner and reason in V60. A crash before sampling may leave only execution uncertainty. A new owner, session, healthy quote or expired cache cannot close the old execution by itself. |
| Kafka, SQL and candles | Acknowledgement, unique SQL delivery, live aggregation, committed reconstruction and historical archive intent are separate. The committed path computes from ordered source deliveries and schedules later changes. Cache recovery, gap bars and preliminary in-memory candles cannot authorize the projection. |
| Exposure | Raw SQL and archive versions remain diagnostic. Legacy candle HTTP responses and the modified Kafka paths advertise UNVERIFIED_V1. Export files, unmarked messages and legacy consumers confer no positive authority. Only QualifiedCandleReader provides the local decision. Downstream adoption remains required. |

The pre-existing historical_coverage_ledger COMPLETE state is a configurable candle-count threshold per trading day. The historical coverage HTTP response counts stored bars. Dataset coverage and quality report revision constituents. These are different populations. None checks tick identity. Never convert a COMPLETE or PUBLISHED legacy status to a positive local inventory. Manifest, export and older direct readers need consumer-side adoption and remain blocked for trusted use.

## What a positive decision means

V60 stores append-only evidence keyed by UUID. Same-content retries are idempotent. Conflicting retries fail. Ranges are half-open with representable SQL boundaries. A known token exception also applies without a canonical ID, avoiding current-master guessing. A bounded unidentified exception applies across matching instruments. Without time bounds the gateway execution window conservatively covers overlapping minutes. No roster is inferred. Unidentified frames may affect more than one instrument. A different, independently attested token can pass outside a scoped gap.

CandleCoverageLedger.attest is an internal audit boundary with no HTTP authoring path. Its caller must provide an **independent** closed capture inventory and its original ordered inputs. The ledger refuses a premature claim without a fenced owner disposition, exact archive revision and committed delivery sequence. It cannot authenticate the completeness of the external roster itself. No live inventory issuer is installed. Never issue a receipt by copying surviving SQL deliveries.

A repeatable-read decision requires all of the following.

1. A valid raw live revision at or before the requested cutoff, a full session slot and an interval-wide historical binding. Each minute must have the same provider, canonical identity, token, master, source generation and consistent venue and symbol. Daily authorization is withheld.
2. A receipt specific to the deterministic committed candle ID and revision. The attested gateway execution covers the entire minute and all receipts and was fenced and disposed before proof. A non-clean execution requires explicit reconciliation. Every applicable exception must predate the proof and appear in its resolved set. Named missing deliveries must actually occur in the expected inventory.
3. A full ordered comparison of provider delivery identity, packet/component position, source generation, stored master, price, nullable cumulative volume, nullable OI, receipt and genuine exchange time to committed tick provenance. Recompute the financial result against the supplied previous cumulative baseline and compare the current closed non-synthetic SQL projection, count and revision. A conflict, replacement or changed tick prevents promotion.
4. For a higher interval, require every expected minute, including corrected neighbours. Enforce cumulative continuity across minute boundaries. Add the minute deltas and counts, carry the latest applicable OI, and use ordered prices for OHLC. Never promote a stored partial rollup.

A success is COMPLETE_LOCAL or RECOVERED_ORIGINAL **within the audited projection inputs only**. Neither covers unknown upstream traffic, exchange-wide completeness or full depth fidelity. The reason on a refusal is a blocking cause, not a count of lost messages. Inspect the evidence list for coexisting causes. Missing proof or an unavailable store must withhold the financial value.

## Clocks, revisions and limits

The cutoff bounds both source availability and proof time. SQL clock_timestamp records evidence creation in the transaction. It does not establish the actual commit instant. The decision applies current safety checks, so a newly discovered exception can withhold a previously readable value. It cannot reconstruct the exact public visibility of an old SQL snapshot. A superseded projection cannot use its old proof. Raw historical lookup still reports the original and corrected versions at their own cutoffs.

A later same-revision dispute is conservative. There is one positive inventory per record. Do not overwrite that receipt, backdate an approval or manufacture a financial revision to resolve a coverage dispute. Independent conflict resolution and a replacement-approval procedure remain open. Use the [runbook](../../09-operations/RUNBOOKS.md#candle-coverage-and-recovery).
