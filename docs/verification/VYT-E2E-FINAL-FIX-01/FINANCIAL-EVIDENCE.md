# Calendar, trade and opening counter evidence

## Installation

Apply V68 after V67 before starting new readers. It adds empty tables, functions and triggers, with no inferred grants or historical backfill. Deploy V68 writers and qualified readers together after fencing older writers. The older reader does not enforce the new gates. For rollback, keep the tables intact, disable affected exports and financial reads, and re-establish the gates with a forward release before reactivation.

* Holiday sync only stages exchange exceptions. An independent STATUS reviewer must authorize each complete year and segment, including ordinary closures and special session exceptions. Insert a unique id, year, segment, source, version, evidence reference, complete=true and the expected digest into market_calendar_attestation. The reference administrator must verify completeness and calculate the digest against the independently approved manifest. Never sign a partial production import by hashing its own staged rows. The database compares the expected digest with calendar_exception_digest(year,segment) and assigns actor and known_at. Recheck after any changed data and use a new version for an amendment. Previously unknown knowledge, absence, a withdrawn grant, empty holidays and mismatch prevent certification. Generic session state is UNVERIFIED. The provider freshness check returns UNKNOWN for enabled providers, reports CALENDAR_UNVERIFIED and omits the undetermined live-feed expectation. An unknown annual F&O calendar excludes contracts expiring today from automatic acquisition. Dated amendments and halt decisions remain scoped independently. The digest covers the annual exception rows for that segment. The schedule version separately names the attestation, deployed rule or amendment, date and opening and closing instants. Changes to the raw annual tables can withhold reads until they match the reviewed manifest.
* A HISTORY reviewer for KITE may record an independently observed cumulative opening value in market_open_counter, with immutable id, provider, canonical UUID, token, source generation, master version, session_open, counter and evidence. This does not grant access or authority to a gateway. The record must match the actual opening boundary and owner scope. There is no implicit zero or automatic production issuer. Treat conflicting evidence as a review incident. Reconcile downstream effects before re-authorizing affected data.
* Use PostgreSQL role separation and the existing market_reviewer grants. Restrict modification of reference tables and function ownership to administrators. Do not give the application permission to issue its own approvals. Keep approval, ingestion, ledger and observer roles separate. Scope any fixture grants to the disposable database.

## Financial semantics

Positive decimal tick increments apply to traded prices. Quote depth, averages, index levels and modeled values have separate semantics. Off-grid raw LTP is quarantined before normalization can become a financial publication. Historical reads, review and derivative exports check selected prices. The export respects the effective replacement or withdrawal.

Kite snapshots retain separate exchange, receipt and trade clocks. An eligible derivative trade observation requires supporting quantity, a positive cumulative increment in the same counter stream and a compatible last-trade timestamp within its minute. Same-price, same-second new trades remain possible. A quote without advancement can update OI independently. It cannot establish an OHLC observation. Ambiguity withholds the trade result. A count is a count of corroborated observations, not an exchange trade count. Unknown baseline, unsupported trade clock precision, mixed authority and counter discontinuity prevent qualification. A book-only minute remains without a trade candle. This alone cannot certify a no-trade interval. Late inputs require ordered reconstruction or authorized review. The in-memory path is provisional. For closed eligibility, use committed reconstruction and an independently sealed complete inventory.

An all-missing OI series remains null. An explicitly reported zero is retained. Rollups use the last observed OI within the contributing span and cannot establish the freshness of a missing later field. PostgreSQL known-at cutoffs are floored to microseconds. Immutable source instants remain distinct from database cutoffs. A historical binding at an earlier cut can reveal its contractual expiry and an already approved chart end. Later observed mapping and master retirements become visible only at or after retirement. Current legal access and fresh chart keys are independently rechecked.

## Focused offline verification

Run Java 21 Maven tests for ContractSessionsTest, MarketReviewTest, ArchiveVintageTest, TradeEvidenceTest, QualifiedExportTest, CandleCoverageTest, CommittedCandleReconstructionPostgresTest, InMemoryCandleAggregatorTest and CandleCorrectionOutboxPostgresTest. Use disposable PostgreSQL and Kafka only. External fixture ledgers and profile-specific verdicts are in the coordinated execution evidence. Neither a current complete local receipt nor a synthetic approval demonstrates provider coverage, exchange fidelity or permission for live use.

## Dataset provenance and private archive handoff

Keep each acquisition job distinct from its dataset publisher. A later revision
that carries an unchanged constituent retains its first published snapshot in
the same dataset schema. The resolver looks up completed processing jobs and
requires the Iceberg inspector to confirm the exact candidate set. A missing
or foreign job, missing acquisition identity, missing pin or unrelated returned
snapshot blocks the read. Expiration of retained snapshots still requires
operational controls. A reprocessing link applies to its exact partition.

Run RevisionSnapshotResolverTest, DatasetLineageServiceTest,
HistoricalDatasetQueryServiceTest, ExportJobExecutionServiceTest and
QualifiedExportTest in the offline main module. The paired archive controls
also exercise a two-day token reuse, separate historical and processing IDs,
review and withdrawal cutoffs, immutable page recovery and private QFAE
consumption. Synthetic permissions, fixture transports and local Iceberg
storage limit these observations to the tested offline contracts.
