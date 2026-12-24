# Interval authority v1

## Reproduced failure

On the reviewed commit, HistoricalArchiveRecord validated width only inside the knownAt branch and only for matching live names or codes. The historical DTO accepted any positive span. Its receipt check only asked if that span had ended. The lake had a broader switch but the same clock bypass. The Java outbox and live SQL selector inherited those checks. See [33 before/after comparisons](counterexamples.csv). Each input has a one-second width.

| Channel | Columns 1, 2 and 3 in each phase | Baseline | Final |
| --- | --- | --- | --- |
| known-java | checkCompletion, new outbox, imported-row query | ONE_MINUTE blocked. MINUTE, SIXTY_MINUTE, DAY and UNKNOWN readable | All refused, all direct imports CONFLICT |
| null-java | DTO created, passed receipt check, archive accepted | All eight historical enum values accepted | Construction fails first, no completed DTO, archive rejects independently |
| known-lake | Validator, Kafka deserializer, unused | Ten declined | Ten declined |
| null-lake | Same two boundaries | Ten accepted including UNKNOWN and ONE_MINUTE | Ten declined |

The baseline tests used the real production classes, disposable PostgreSQL and the actual deserializer with synthetic ConsumerRecords. A rejected insert was followed by an explicit legacy SQL import to exercise the reader. This demonstrates an application boundary defect. Neither a broker actually sending a one-second minute nor the presence of malformed production rows was established.

## Contract

1. Preserve the raw interval and provider. Resolve a declared interval to one width for validation. Both TimeFrame implementations run the same independent vectors. The offline audit compares the two resolver bodies as well. Do not merge transport records solely because aliases share a duration.
2. Measure an exclusive end from the start. Exact minutes are required intraday, independently of availability. The [Kite historical contract](https://kite.trade/docs/connect/v3/historical/) supplies the request spellings below. Numeric strings are limited to the existing Dhan intraday adapter. Bare numeric values for another provider, blank values, ambiguous case like 1M, and unknown aliases fail closed. A missing request parameter with an explicit REST default is distinct from a missing stored declaration.
3. Calendar qualification is a second test. Use the instrument's market segment and the date in Asia/Kolkata. Use dated sessions including curated special sessions, segment holidays and weekends. On a normal [NSE day](https://www.nseindia.com/market-data/market-timings), 09:15 to 15:30 IST corresponds to 03:45 to 10:00 UTC. Anchor the grid at the actual open and require a full in-session interval. The 15:15 to 15:30 tail cannot supply a completed hour. Session tests use controlled regular, closed and special windows. The quality of the installed holiday and special-session data still matters.
4. Validate completion separately. A generated closed value requires generation at or after the end. A historical response cannot end after acquisition. Ingestion must be at or after the end. When original availability exists it must lie between end and ingestion. No clock is inferred from a width, storage time, calendar close or replay. Original knowledge stays nullable. A valid unknown clock still cannot authorize a point-in-time result.
5. Query the revision chain at the requested cutoff and then require separate positive acquisition proof. The Java selector retains nanosecond knowledge. The lake rejects bucket clocks finer than microseconds and preserves the original knowledge text. A raw archive value cannot authorize the coverage gate.

| Live name | Historical | Kite | Code | Dhan intraday | Width |
| --- | --- | --- | --- | --- | --- |
| ONE_MINUTE | MINUTE | minute | 1m | 1 | 60 s |
| THREE_MINUTE | THREE_MINUTE | 3minute | 3m | - | 180 s |
| FIVE_MINUTE | FIVE_MINUTE | 5minute | 5m | 5 | 300 s |
| TEN_MINUTE | TEN_MINUTE | 10minute | 10m | - | 600 s |
| FIFTEEN_MINUTE | FIFTEEN_MINUTE | 15minute | 15m | 15 | 900 s |
| THIRTY_MINUTE | THIRTY_MINUTE | 30minute | 30m | - | 1800 s |
| ONE_HOUR | SIXTY_MINUTE | 60minute | 1h | 60 | 3600 s |
| ONE_DAY | DAY | day | 1d | separate daily route | See below |

Daily transport retains the existing next-local-day convention at the same wall time. DhanHistoricalClient also constructs an end at the next local midnight. Retain the tested Dhan 09:15 start for that form and reject a one-second fragment before midnight. The initial strict duration attempt broke this adapter fixture. See [the failed run](logs/intervalMain.txt). This exception is based on repository behavior. The [Dhan documentation](https://docs.dhanhq.co/api/v2/historical-data/get-daily-historical) did not independently establish all live daily anchors or provider truncation conventions. Daily and session-tail trusted eligibility are withheld.

## Actual boundaries

* KiteHistoricalClientImpl and DhanHistoricalClient calculate an end from a start and the requested interval. Both construct HistoricalCandleRecord. HistoricalDataServiceImpl checks provider, identity, minute window, overlap and acquisition on synchronous gaps. The constructor protects backfill and gap records before writes. A computed end alone cannot verify the actual source sampling period.
* CandleBar closure, JdbcCandleRepository writes, correction and HistoricalStreamReplayEngine replay require declared scope and completion evidence. Legacy SQL candle storage derives the end from the stored timeframe. An absent original end cannot be recovered from that schema. Unknown stored timeframes no longer silently become one minute.
* HistoricalArchiveEventPublisher checks identity over the interval. JdbcHistoricalArchiveOutboxRepository checks completion at insertion. Dispatch and HistoricalArchiveSpoolReplayEngine recheck after JSON. ArchiveRevisionHistory checks width even before returning UNKNOWN_KNOWLEDGE. Impossible legacy rows stay present and are withheld.
* ArchiveRecordDeserializationSchema invokes ArchiveRecordValidator. Conversion and Iceberg selection validate width. SessionAwareTimeframeDerivationEngine checks slot width, alignment and binding. Missing or capped constituents yield diagnostic partial records. The lake can retain the tagged partial row. IcebergHistoricalQueryReader refuses to expose it as a completed value. Legacy lake rows with unknown coverage never grant trusted use.
