# OPS-09 to OPS-11 consumer boundaries

These checks used unmodified downstream Java source on main, compiled in a separate directory with the MBDC test classpath. No downstream service, persistence layer or alert delivery ran. The three catalog obligations remain **BLOCKED for deployed integration**. The following component results are fresh. Results represent the final run of each fixture. The earlier QFAE run without the shadow reader is excluded.

## OPS-09 - QFAE

[QFAE 7031f001a1f75923cbd139f1b599b1cdd34fff54](https://github.com/vishalsgite/Quantitative-Financial-Analytics-Engine/tree/7031f001a1f75923cbd139f1b599b1cdd34fff54/src/main/java/com/qfae/ingestion) - `ContractProbe.read` and `ShadowProbe.check`.

MBDC decoded and normalized two synthetic Kite FULL futures packets. Its tick and durable producer factories serialized those events plus a minute bar, a synthetic gap and a correction supplied directly to the fixture. The read_committed consumer accounted for all five acknowledged records by topic, partition, offset, event UUID and expected multiplicity. Each topic used partition 0. This tests wire compatibility and excludes the production database, consumer groups and replay. The checks stopped at QFAE handler entry except for the synthetic exclusion. Event deduplication storage and final financial handlers were substituted.

| Topic and offsets | Unmodified QFAE consumer processRecord | Separate ingestion/shadow/MbdcObservationDecoder |
|---|---|---|
| marketdata.ticks.normalized 0, 1 | consumer/NormalizedTickConsumer matched token 258, UUID key, ingress, LTP 100.25, LTQ 5, ATP 99.50, volume 1,000,000, OI 0, OI high/low 500/0, buy/sell 1,801/2,203 and all ten depth levels. Exchange clock matched on 0. | Synthetic dated FUT binding resolved. 0 ACCEPTED, 1 CLOCK_UNVERIFIED. Original last trade, receipt, Kafka time, source instance and fallback label preserved. |
| marketdata.candles.1m 0, 1 | consumer/OneMinuteCandleConsumer matched UTC bucket, OHLC 100/105/98/102, volume 45, OI 0 and generation time. Real handler/CandleEventHandler filtered the synthetic bar. | ACCEPTED, BAR_NOT_ELIGIBLE |
| marketdata.candles.corrected 0 | consumer/CandleCorrectedConsumer matched correction ID, sequence 1, application clock, close 102 to 103 and volume 45 to 49. | ACCEPTED at decode, predecessor application untested |

**Downstream adoption gap.** In the legacy path, `model/IncomingMarketEvent.UpstreamTimestampSource` decodes LAST_TRADED_FALLBACK as MISSING and uses ingress for effective time. The last trade and delivery survive in raw payload only. The 14-field tick omits them. `deserializer/MarketEventEnvelopeDeserializer.java:147` reads publisherId, leaving publisherInstanceId null for MBDC sourceInstanceId. The canonical UUID is retained as the partition key. The separate shadow decoder recognized both fields and withheld the fallback quote. Verify the deployed reader, reference grants, correction application, offset handling and downstream storage before relying on source parity. There was no observed MBDC serialization loss in these records.

## OPS-10 - GMIE

[GMIE ef9d56e7c8077eb0b8c906c9539cf8ec5ccd2365](https://github.com/vishalsgite/global-market-intelligence-engine/tree/ef9d56e7c8077eb0b8c906c9539cf8ec5ccd2365/src/main/java/com/zerored/gmie/integration) - `ContractProbe.gmieCompany`.

`MbdcBrokerInput` consults `MbdcInput.authorizationKey`. The key check recognized the Kite exchange tick, minute and correction and withheld the fallback tick. Both committed Dhan COMPANY revisions in the loopback SupplementProbe reached the GMIE key check and the acceptedFixture provider gate. They produced no key and state INCOMPATIBLE. No grant or binding is passed after the provider gate. The producer-side test checked delivery IDs, original receipts and company payload revisions 41 and 42 in SQL and Kafka. No specialist Dhan COMPANY or NEWS reader was identified. Neither revision import nor news handling in GMIE is proven.

## OPS-11 - Sentinel

[Sentinel 525390de12d909c1f88e024b095fd174f7618986](https://github.com/vishalsgite/nifty50-sentinel/tree/525390de12d909c1f88e024b095fd174f7618986/src/main/java/com/zerored/sentinel/market) - `ContractProbe.sentinel`.

`KiteCashDecoder` decoded one independent NSE cash FULL frame, retaining paise prices, quantities, source clocks and depth. It rejected the FUT frame as NON_CASH_PACKET and skips OI words for cash. Four direct `MarketRuntime.Status.serving()` checks withheld incomplete coverage and RECOVERY_REQUIRED even with a full coverage flag. Only healthy full coverage served. Static paths `MarketActivationHealth`, `MarketRuntime.java:330` and `store/MarketJournal.java:184-192` concern Sentinel's own market gaps. No MBDC interruption reader was identified. A real alert, persistent gap across recovery and cross-service coverage remain unverified.

Reproduction uses the adjacent downstream probes and their README. Keep the five market records and two COMPANY revisions separate from market-day counts.
