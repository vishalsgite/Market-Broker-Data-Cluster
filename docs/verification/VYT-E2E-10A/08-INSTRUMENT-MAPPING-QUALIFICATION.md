# Instrument mapping

Offline scope covers 28 ID rows. Each fixture and its boundary are named in the scenario matrix.

- RosterChecks loaded a 30,011-row synthetic master. The independently permitted subset matched 50 equities, 2 indices, 2 futures and 8 options. The lookup preserved strike 25000.00 with a 25000 key. Duplicate token 30105 with a conflicting strike failed validation without replacing the installed version.
- MasterIntegrityTest, MasterIdentitySnapshotTest and MasterOverlapTest cover invalid final rows, immutable nested views, same numeric strikes, multi-venue symbols, resolver restart and activation races. ArchiveVintageTest binds the same Dhan security 111 independently on NSE_EQ and NSE_FNO. SegmentHistory sent 100 on both segments, checked both identities before and after transport and rejected a changed mapping.
- JdbcInstrumentContractSpecHistoryRepositoryPostgresTest checks lot 75 and tick 0.05 versus 65 and 0.10 at the dated transition down to one nanosecond. A request spanning incompatible terms remains unresolved. Dividend reimport and correction are reference revisions. No adjustment arithmetic was introduced.
- V66 adds a withdrawal observation clock. For point-in-time membership use GET /api/v1/reference-data/index-constituents/{indexCode}/membership with both asOf and knownAt. Cutoff reads withhold a membership until any supplied announcement, the observation and ingestion are known. An unobserved departure remains hidden. Once observed, its end date is exclusive. Legacy closed rows without a reliable notification clock are unavailable to cutoff reads. Existing date-only queries retain their prior semantics.

Synthetic membership dates and calendar rules do not supply official historical membership, contract rolls, delistings or corporate actions. Historical authority still depends on source vintages, effective dates and original acquisition records.

## Effective-date and knowledge boundary probes

A child process halted at the second mapping operation. Live lookup remained withheld before restart reconciliation. A separate test superseded a partially installed 1,024-instrument roster after its first batch and reopened only the converged version. The two mechanisms have independent witnesses in MasterOverlapTest.

The original PostgreSQL read admitted a 2:1 split one nanosecond early. The corrected cutoff returns zero rows until the actual publication microsecond and one at publication. Reimported split evidence produced one revision. Independently supplied terms change from 0.05 to 0.10 exactly on the dated boundary. MBDC does no adjustment arithmetic.

Both corporate-action publication and membership inputs could round backwards at storage. Sub-microsecond source publication, membership observation or membership announcement instants are now refused before mutation. Send the original timestamp with up to six decimal places. A more precise source requires explicit handling, never client-side truncation. A dividend revision submitted via MockMvc at .123456001Z previously returned 200 and replaced the prior value. It now returns 400, as does .123456999Z. Both preserve the original. Earlier rounded evidence cannot be recovered without the source.
