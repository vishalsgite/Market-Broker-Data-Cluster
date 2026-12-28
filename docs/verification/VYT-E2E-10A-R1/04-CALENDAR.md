# 04 · NSE calendar and financial boundaries

## Dated evidence

The [SEBI review](https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/1796034497050.pdf),
[NSE/FAOP/77753](https://nsearchives.nseindia.com/content/circulars/FAOP77753.pdf) (3 December, citing 77356 of 6 November) and
[NSE CAS 2.0 FAQ](https://nsearchives.nseindia.com/web/mediaattachment/2026-11/FAQs_for_CM_and_FO_FOR_CAS_2.0_20261109152618.pdf)
questions 3–15 and 72 establish the normal timetable below. The direct 77356 file could not be independently retrieved. See also
[NSE Clearing CMPT77603](https://nsearchives.nseindia.com/content/circulars/CMPT77603.pdf) and the
[preceding timetable](https://nsearchives.nseindia.com/web/mediaattachment/2026-10/FAQs_on_Closing_Auction_Session_CAS_in_the_CM_and_changes_in_FO_Segment_ver3_20261023220345.pdf), questions 3–8.
No later applicable amendment was identified in this check. Reconfirm before use.

| Normal session in IST | Index derivative, expiry date | Later index derivative | Equity continuous | Index context |
|---|---|---|---|---|
| Before 3 Aug 2026 in the supported baseline | 15:30 | 15:30 | 15:30 | 15:30 |
| 3 Aug through 6 Dec | 15:40 | 15:40 | 15:15 if CAS eligible, else 15:30 | 15:30 |
| From 7 Dec | 15:30 | 15:45 | 15:30 | 15:30 |

Open at 09:15 inclusive. All continuous ends exclusive. Benchmark and India VIX windows bound eligible observations. Neither represents an exchange trade in the index. On normal December expiry dates the 15:00–15:30 constituent reference interval is separate from the later publication of a settlement value. No expiry instant for valuation or settlement publication is inferred from a trading cutoff. QFAE requires dated valuation expiry independently. For eligible cash names CAS begins after continuous close. Entry has a random closure, by 15:40, and matching/confirmation runs through 15:45. A scheduled ceiling does not timestamp an actual auction print.

Annual reference inputs include [2026 F&O holidays](https://archives.nseindia.com/content/circulars/FAOP71777.pdf), [January changes](https://nsearchives.nseindia.com/content/circulars/CMPT72276.pdf), [Budget](https://nsearchives.nseindia.com/content/circulars/CMPT72389.pdf) and [F&O Muhurat](https://archives.nseindia.com/content/circulars/FAOP76940.pdf). Reconcile the complete local calendar for each year before deployment, including per-security CAS, holidays and special sessions. No claim for a missing historical master, ad-hoc exchange changes, CAS identifier file, a new calendar year or professional data rights.

## Execution paths

* `calendar/service/NseSchedule` loads the versioned classpath CSV. Segment state and transport availability use the widest regular end. `ContractSessions.at` requires unambiguous V62 terms, approved underlying, applicable expiry and a knowledge cut. V67 per-contract day overrides take precedence. `UNRESOLVED` withholds. Historical readers need the actual calendar seed as well as the recorded revisions.
* The authenticated calendar contract binds canonical UUID, provider-local chart token, date and cutoff. Read open, close, exceptions, version and auction status. Segment state alone and the legacy window's state field are insufficient. Supply an approved `market_day_revision` including continuous hours and both auction cutoffs for a specifically scheduled auction. An explicit continuous-only schedule excludes CAS. Without a grant the normal equity deadline is informational. The ambiguous CAS 1 equity tail stays uncertain. Benchmark and VIX have no CAS.
* Subscription eligibility is recalculated at the cutoff in discovery, rolling ATM, anti-churn, futures and Dhan roster refresh. Subscription and raw receipt do not certify financial eligibility. Hybrid reads check the current continuous scope. Kite remains the only analytical candle producer.
* Chart request chunking keeps provider half-open bounds. Backfill validates origins against the contract window. Ledger and dataset manifest compare coordinate sets, duplicates and off-grid starts, including an expected partial last start. In-memory and committed minutes, rollups, qualified reads, derivation, stale reprocessing, recovery and EOD use contract schedules. Full-width analytical rollups with a partial last constituent window are withheld. No invented short bar. Historical derivation conservatively withholds an interrupted full-day task.
* The raw journal, Kafka tick envelope, Redis observations, Rust sidecar and Flink archive remain observation evidence. No grant to trade, infer a full session or use an old immutable snapshot as current. A notice invalidates dependent reads. Readers must refetch historical status at the required knowledge cut. External archive materializations and old cache clients do not automatically reinterpret these notices.

`ContractSessionsTest` exercises SQL schedules for seven identities on 8 December, earlier regimes, every supported intraday width, 375 versus 390 and both wrong-width controls. It probes 09:14:59, open, 15:29:59, 15:30, 15:30:01, 15:35, 15:44:59, 15:45, post-close and next day. It tests missing/ambiguous identity, a shortened 225-minute revision and a separate cash CAS authorization. This fixture uses a synthetic contract view and ledger. The review and gateway tests also exercise populated mappings. Weekly and monthly contracts use the supplied expiry date, never an inferred weekday.
