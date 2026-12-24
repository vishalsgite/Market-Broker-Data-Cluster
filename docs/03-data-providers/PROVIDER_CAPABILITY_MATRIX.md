# Provider Capability Matrix (Current Source, Re-verified)

This matrix is derived directly from current source code (not solely inherited from prior
documentation). Each row cites the authoritative code location. See the per-provider documents
for full detail and caveats: [`KITE_CONNECT_INTEGRATION.md`](./KITE_CONNECT_INTEGRATION.md),
[`DHAN_INTEGRATION.md`](./DHAN_INTEGRATION.md), [`ANGEL_ONE_INTEGRATION.md`](./ANGEL_ONE_INTEGRATION.md).

For current assignments see the [VYT-E2E-07 authority matrix](../verification/VYT-E2E-07/02-PROVIDER-FIELD-AUTHORITY-MATRIX.csv). A complementary JVM Dhan route can share the Kite gateway owner. Existing restricted deployments still require Kite-only ingress.

## Pre-10.2A data scope and provider evidence

MBDC revision `80ebf35f2988bbca402658c9284dfc5c73e76418` and QFAE revision `680efd167b46ca6a105e04f206d5e27b4520de81` were reviewed. Local HEAD and GitHub `main` matched for both. This is a documentation review. Provider docs establish advertised capabilities, repository tests establish the named implementation paths, and F1/F2 synthetic fixtures establish isolated runtime behavior. The review did not contact a live broker or measure current stored coverage. Source and test references below are class/method names under the corresponding main/test Java trees. P0 is correctness and core readiness, P1 justified expansion, P2 research. Historical support always depends on the licensed source, retained evidence, recorded availability and dataset coverage.

### MBDC data requirements

| ID, priority, status | Business purpose and required fields | Source, storage and verification | Live/history, limits and disposition |
| --- | --- | --- | --- |
| M-A01 P0 IMPLEMENTED — VERIFICATION PENDING | NIFTY and BANKNIFTY spot, India VIX context. Require canonical index ID, provider token, LTP and source/ingress clocks. | `KiteLiveMarketDataProvider`, `NormalizedTickSerializer.serialize`, adaptive configuration and `KiteLiveMarketDataProviderTest`. Normalized Kafka and retained ticks/candles. | Index packet fields differ from tradeable quotes. Do not expect exchange-traded volume/OI/depth for spot indices. Historical candles only where source and pin establish coverage. Validate actual configured cohort and cross-check availability before consumer use. |
| M-A02 P0 PARTIAL | Individual futures and CE/PE with maturity, strike, side, canonical and provider IDs and requested/selected coverage. | `AdaptiveSubscriptionSelectionEngine.evaluate`, `SubscriptionReconciler.computeReconciliationPlan`, `AdaptiveSelectionPolicyTest`, `SubscriptionReconcilerTest`. Dynamic add/remove/mode via broker adapter, normalized Kafka, candle archive. | Current caps are two futures and three option expiries per underlying, up to 48 option legs per underlying and 150 selected instruments total. Qualify near/next and configured strikes. Far-month capture is outside current default and P1 expansion; do not claim broad strikes or historical expired coverage. Spot/futures fan-out raises QFAE work. |
| M-A03 P0 VERIFIED | Expose LTP/LTQ, cumulative volume, OI, book levels/quantities where supplied; OHLC by interval, exchange time, last trade, receive/ingress and event provenance. | `NormalizedTick`, `NormalizedTickSerializer.serialize`, `MarketEventEnvelope`, `JdbcCandleRepository`; provider and candle integration tests. Normalized Kafka, Timescale and archive. | Full mode is snapshot depth. Normalized tick includes system ingress, exchange time with quality/source, and separate nullable last-trade timestamp. Derived candle OHLC uses bucket and provenance; provider-native OHLC is not a universal normalized tick field. Never backdate a receive/ingestion absence to trade time or assume universal field occupancy. |
| M-B01 P0 VERIFIED | Stable canonical identity, provider mapping, strike/side/expiry and historical revisions for valuation/joins. Require provider ID, mapping validity, exact maturity and source observation metadata. | `InstrumentContractSpecController.findObserved/findObservedBatch`, `JdbcInstrumentContractSpecHistoryRepository`, mapping sync and F1/F2 wire fixtures. PostgreSQL and authenticated reference API. | Observed-as-of terms differ from independently attested exchange-effective history. Maturity uses evidenced session, changing tokens retain separate provenance. Require fail-closed validation for unmapped or ambiguous legs. |
| M-B02 P0 PARTIAL | Exact maturity/settlement, observed tick/lot changes, regular/shortened/special sessions, risk-free and carry evidence. Require date/effective interval, knowledge/source/receipt, currency, tenor and quote units. | `VerifiedSessionController.resolve`, `DerivativeExpiryResolver`, `JdbcRiskFreeRateRepository.findObservationAsOf/findLatestAsOf`, `InstrumentContractSpecController`. PostgreSQL/API. F1 window tests and `JdbcRiskFreeRateRepositoryPostgresTest`. | Verified calendar distinguishes unknown from closed. Legacy schedule defaults and past imported specs do not prove historical completeness. Exact-rate-date path is strict. Series route defect M-G03 affects QFAE cold acquisition/eligible historical reads. Observed rates and approved carry assumptions remain distinct. |
| M-B03 P1 IMPLEMENTED — VERIFICATION PENDING | Corporate actions and time-qualified index constituents/weights for return adjustments, sector and contribution analysis. Require canonical IDs, effective/ex dates, known/publication timestamps, revision, source and weights. | `CorporateActionController.findActiveAsOf`, `IndexConstituentController.findMembershipAsOf/importWeight` and respective JDBC repositories/Postgres tests. Durable imports and REST, no broad population demonstrated. | Verify actual authorized point-in-time population and completeness before using. Keep basket joins/feature attribution in Service 3. |
| M-C01 P1 PARTIAL | Constituent/heavyweight prices and volumes, sector and broader indices, breadth inputs. Require evidence for time-qualified constituent universe, price, size and clock. | Equity/index instrument catalogue, `KiteLiveMarketDataProvider`, manual and adaptive subscription paths; fixture evidence covers adapters and selection. Kafka and retained candles for admitted scope. | Can use existing licensed quote classes. Default derivatives/benchmark scope does not establish whole-market capture, backfill or complete breadth. Select justified cohorts and align in Service 3. |
| M-D01 P1 EXTERNAL DATA SOURCE REQUIRED | FII/DII cash flows and participant aggregate futures/options positioning. Require report date/category, measure/units, coverage, official publish/receipt, revisions. | No production MBDC importer for these reports was found. Official NSE publishes aggregate reports. | Add later only with authorized source, immutable raw document/revision and known clocks. Daily aggregate statistics support delayed context. Individual proprietary/client positions and trade intent are unavailable from these reports. [Cash flows](https://betanseapi.nseindia.com/static/all-reports/historical-equities-fii-fpi-dii-trading-activity), [derivatives reports](https://betanseapi.nseindia.com/all-reports-derivatives). |
| M-E01 P1 EXTERNAL DATA SOURCE REQUIRED | GIFT Nifty, USD/INR, crude, sovereign yields and major US/Asian indices. Require venue/contract/currency, sessions, source clocks, revisions and rights. | No verified configured ingestion for these series. Same-entitlement homogeneous exchange quotes may reuse an existing provider abstraction after review. | Otherwise isolate auxiliary acquisition, source quotas and storage. Features align sessions and FX in Service 3. Verify economic value and data availability before any new provider. |
| M-E02 P2 EXTERNAL DATA SOURCE REQUIRED | RBI/Fed decisions, economic releases, material corporate announcements and reliable timestamped news. Require publication/receipt, revisions, release/embargo and instrument/issuer tags. | No verified pipeline. Keep independently versioned events separate from normalized market ticks. | License/verify sources, support replay as published, keep classification in downstream feature work. Optional for the initial cohort. |
| M-F01 P0 PARTIAL | Roughly three years of eligible exact futures/options and underlying candles. Require canonical contract, provider resolution, expiry, OHLCV, optional historical OI, dataset revision and quality per window. | `ResearchDatasetController.getRevision/getCoverage/getQuality/queryHistoricalData`, historical job/outbox, Iceberg archive, research publication and archive tests. | Archive and exact queries exist for imported data. Three-year coverage per maturity/strike and verified specs/calendars is unproven. Kite continuous futures are daily, and neither continuous nor rolling series proves exact expired options. Prompt 11 needs a revision-pinned acquired-data inventory. |
| M-F02 P1 VERIFIED | Dhan ATM-relative historical options for relative strike/maturity research. Require underlying, expiry flag/code, ATM offset, CE/PE, interval, timestamp and available fields. | `DhanRollingOptionClient.fetchSeries`, `RollingOptionIngestionCoordinator`, PostgreSQL/V40, outbox, Flink/Iceberg reader and bounded export. `DhanRollingOptionClientTest`, `RollingOptionIngestionPostgresTest`, `RollingOptionHistoricalQueryServiceTest`. | Code/fixture verified. Historical only and operator gated. Absolute strike when supplied does not establish an immutable option-contract identity. No full live archive coverage or distinct research dataset revision pinning for rolling series demonstrated. |
| M-F03 P1 PARTIAL | Historical quote/depth research needs sourced level quantities, exchange/ingress clocks and retained point-in-time evidence. | `GzipJsonlLocalArchiver` captures embedded depth; [KI-61](../11-knowledge-base/KNOWN_ISSUES.md) records missing archive read/restore and historical tick API. | Retained cold data differs from accessible history. No evidenced historical depth backfill from supported broker candle APIs. Keep capture supplemental and chunk-drop safety gated before archive-dependent research. |
| M-F04 P0 VERIFIED | Immutable candle correction evidence for replay and QFAE predecessor recovery. Require provider/token/canonical identity, timeframe, bucket, sequence, full before/after, recorded/optional publication clocks. | `CandleCorrectionEngine`, `CandleCorrectionEvidenceController.read`, outbox/PG and associated engine/outbox tests. Kafka plus authenticated bounded recovery interface. | Retained validated sequence only. Missing lineage returns explicit unavailability. Routine quote payloads lack equivalent provider-native retraction authority. |
| M-G01 P1 VERIFIED | Observe broker snapshots/market-by-price up to the feed mode. Need visible level, price, size, freshness and source. | `NormalizedTick.marketDepth`, market-depth quality rule, adapter tests and per-tick persisted JSONB. | Live coverage limited by feed, entitlement, mode and snapshot cadence. Not an exchange order population. Approximate liquidity measures belong to QFAE; event features belong to Service 3. |
| M-G02 P2 PROVIDER BLOCKED | Complete individual prints with aggressor side and market-by-order, book reconstruction, hidden liquidity and queue position. Need ordered trade/order identities, amendments, side, sequence and authoritative reconstruction inputs. | No supported broker normalization path or verification. | Some specialized feeds could provide additional observables with distinct licensing and storage cost. Hidden quantities and exact own queue position remain unsupported without independently sufficient evidence. Exclude from current scope. |
| M-G03 P0 PARTIAL | Strict rate series selection by effective and actual knowledge for managed pricing. Need effective/observation dates and publication, declared availability and actual retrieval instants. | `JdbcRiskFreeRateRepository.findLatestAsOf` vs `findObservationAsOf` and `RiskFreeRateServiceImpl.resolveAsOf`. PostgreSQL-backed exact-date tests exist. | G3 adds the strict latest-applicable pricing route. The legacy latest series route still orders by declared availability. MBDC owns source selection. Require a test where backfill retrieved after requested cutoff is excluded and an older-date revision does not displace a later applicable observation. Exercise QFAE bootstrap and earlier knowledge; preserve the existing exact-date correction contract. |

### Provider-supported versus unavailable

| Provider | Public evidence | MBDC integration and qualification boundary |
| --- | --- | --- |
| Kite Connect | Index packets and full tradeable quotes with five visible levels; historical OHLCV and optional OI; NFO/MCX continuous daily futures via current token. [WebSocket](https://www.kite.trade/docs/connect/v3/websocket/), [historical candles](https://www.kite.trade/docs/connect/v3/historical/). | Fixed configured live route and candle adapter. This does not prove live entitlement/coverage for every requested series or expired option, historical depth, aggressor side or a complete order feed. |
| DhanHQ | Vendor materials describe live feed, quote and depth products, daily/intraday candles and ATM-relative expired-options series. The inspected portal redirected to a generic page, so exact depth/session caps and guaranteed history span are unverified here. [Dhan developer portal](https://developer.dhanhq.co/), [official SDK historical client](https://github.com/dhan-oss/DhanHQ-py/blob/main/src/dhanhq/_historical_data.py). | Live adapter/sidecar remains disabled by default and policy-gated. Historical ordinary candles and a separate rolling-options path exist. Ordinary exact expired derivatives remain blocked by the source guard. Do not project advertised depth entitlements into the normalized production schema. |
| Angel One SmartAPI | Direct market-data portal returned unauthorized. The official SDK demonstrates WebSocket V2 and candle calls. Exact limits, historical OI/depth and expired derivative coverage are unverified. [Official SmartAPI SDK](https://github.com/angel-one/smartapi-python). | Live adapter and instrument master exist, are outside active live policy. No MBDC historical adapter. |
| Shared limits | No reviewed contract establishes provider-authoritative historical normal quote retraction, complete individual exchange prints with side, queue, hidden liquidity, or historical order reconstruction. | Use observed snapshots, eligible candles and explicit lack of history. Avoid claiming a delayed report can recover real-time positioning. |

Preserve the MBDC freeze. The only immediate MBDC remediation candidate is M-G03 with a compatibility review. Capture representative manifests and placement/clock evidence for current scope. Reuse existing adapters for separately justified, licensed homogeneous market data. Keep disparate official event/report sources isolated if approved later. Do not add feeds, expand live subscriptions, change infrastructure or promote authority in this review.


## 1. Activation / live-broker policy

| Provider | Registered as `LiveMarketDataProvider`? | `live-feed-enabled` default | Can be *the* active live broker today? |
|---|---|---|---|
| Kite | Yes | Default | Selected unless a Dhan gateway is explicitly enabled |
| Dhan | Yes | Disabled | Opt in through the [DHAN-03 settings](../verification/VYT-E2E-DHAN-03/03-CONFIGURATION-AND-ACTIVATION.md) |
| Angel One | Yes | Disabled | No |

LiveMarketDataProvider selects one feed. Legacy tick processing keeps Kite lineage when draining a previous deployment. The [DHAN-03 matrix](../verification/VYT-E2E-DHAN-03/02-PROVIDER-CAPABILITY-MATRIX.csv) supersedes the earlier Dhan inventory.

Historical-provider selection is **independent** and configurable:
`marketdata.provider.historical-selection` (default `kite`; `dhan` is also valid per
`@ConditionalOnProperty` on `DhanHistoricalClient`). Angel One has no historical client to select.

## 2. Live data

| | Kite | Dhan | Angel One |
|---|---|---|---|
| Live WebSocket adapter implemented | Yes | Yes | Yes |
| `capabilities().liveMarketDataSupported()` | `true` | `false` (unverified) | `false` (unverified) |
| Binary tick decoding location | Java (`KiteBinaryPacketDecoder`) | Java operational, Rust shadow | Rust sidecar (no Java decoder) |
| Subscribe/unsubscribe ack from provider | None (inferred from tick flow) | JSON request/response, no formal ack confirmed | JSON request/response, no formal ack confirmed |
| Heartbeat | Shared `HeartbeatMonitor` | Shared `HeartbeatMonitor` | Text `"ping"`/`"pong"` + shared monitor |
| Max WebSocket connections (configured) | 1 (`@Max(3)`) | 5 | 1 (vendor cap documented as 3) |
| Max tokens/connection (configured) | 3000 | 5000 | 1000 |
| Max depth levels decoded | 5 (bid+ask) | 5 ordinary, separate 20 and 200 | 5 via Snap Quote mode (mode 4/20-level not decoded) |

## 3. Historical data

| | Kite | Dhan | Angel One |
|---|---|---|---|
| Historical client implemented | Yes (`KiteHistoricalClientImpl`) | Yes (`DhanHistoricalClient`) | **No client exists** |
| `historicalDataSupported` | `true` | configurable/active when selected | `false` |
| Supported intervals | Per `HistoricalInterval` enum (via Kite SDK) | MINUTE, FIVE_MINUTE, FIFTEEN_MINUTE, SIXTY_MINUTE, DAY (no 25-min) | n/a |
| Rate limit | 3 req/sec (`historical-max-requests-per-second`) | Configurable, default `0` (`max-requests-per-second`) | n/a |
| OI in historical response | Yes (`fetchOpenInterest` flag) | Yes (`oi` field, validated) | n/a |
| Continuous-contract requests | Supported via SDK `continuous` flag | **Explicitly rejected** | n/a |
| Exact-contract (expired option) history | Unverified/undocumented limitation (per prior capability matrices) | **Explicitly blocked** by source guard (expired CE/PE/FUT rejected before API call) | n/a |
| ATM-relative rolling options history | n/a (not Kite's product shape) | Implemented via `DhanRollingOptionClient`; separate ATM-relative dataset | n/a |
| Historical option-chain snapshot | Not supported | Not supported | n/a |

## 4. Instrument types supported (instrument master coverage)

| | Kite | Dhan | Angel One |
|---|---|---|---|
| Equity | Yes | Yes (`NSE\|E`→`NSE_EQ`) | Yes |
| Futures | Yes | Yes (`NSE\|D`→`NSE_FNO`) | Yes (subject to parser's supported-exchange list) |
| Options (CE/PE) | Yes | Yes | Yes (subject to parser's supported-exchange list) |
| Indices | Yes (index quote packet type decoded live) | Parser recognizes `IDX_I` rows | Not independently confirmed in this pass |
| Instrument master source | Zerodha instrument dump (exact URL not independently confirmed — see Kite doc) | CSV, `instruments-url` (default `images.dhan.co/api-data/api-scrip-master.csv`) | JSON, `instruments-url` (default `margincalculator.angelone.in/.../OpenAPIScripMaster.json`) |

## 5. Authentication mechanism

| | Kite | Dhan | Angel One |
|---|---|---|---|
| Mechanism | BSS starts owner-initiated manual login and exchanges the one-use callback request token. S1 consumes the authorized BSS generation. | Static, manually generated access token + client ID (no OAuth) | `loginByPassword` (client code + PIN + TOTP) → JWT + refresh token + feed token |
| Refresh | None — requires fresh interactive login | None — static token must be manually regenerated in Dhan console | `refresh()` method exists but normal path re-logs-in; session expires at next IST midnight |
| Token persistence | BSS persists encrypted sessions in its dedicated PostgreSQL schema. S1 caches authorized credentials in memory. | Held in configuration (static); no app-side rotation | **In-memory only**, no DB persistence |
| Scheduled validity checks | Central BSS profile validation and S1 generation polling | None found | None found beyond in-flow expiry checks |

## 6. Rate limits (as configured/documented in source)

| | Kite | Dhan | Angel One |
|---|---|---|---|
| Historical REST | 3 req/sec | Configurable (`max-requests-per-second`, default `0`) | n/a (no historical client) |
| Live WebSocket subscribe pacing | Not separately rate-limited beyond token budget | Not separately rate-limited beyond token budget | Self-imposed conservative `1 req/sec` constant (`CONSERVATIVE_LIVE_REQUESTS_PER_SECOND`), explicitly **not** a documented Angel One limit |
| Repository WS budgeting assumptions | One active S1 socket by default with up to 3,000 tokens. BSS bounds the shared API-key allocation to three slots. | 5 WS / 5000 tokens/connection | 3 WS / 1000 tokens/session (documented; configured conservatively as 1/1000) |

## 7. Summary verdict

| Provider | Live data | Historical data | Instrument master | Active today |
|---|---|---|---|---|
| **Kite** | Java | Provider candles | Yes | Default |
| **Dhan** | Java v2 and specialist channels, broker unverified | Fixed and rolling | Yes | Explicit selection |
| **Angel One** | Partial (transport only; decoding delegated to Rust sidecar, unverified live) | **None** | Yes | No (disabled by default; policy-blocked from live role) |

## 8. Known documentation staleness identified during this pass

The following prior documents contain claims contradicted by current source and should be treated
as historical/superseded rather than current fact:
- `../S1_PROVIDER_CAPABILITY_MATRIX.md` and `../service-1-phase4/PHASE_4_PROVIDER_CAPABILITY_MATRIX.md`
  claim "no Angel One code exists" / zero live-feed or instrument-master implementation — contradicted
  by `AngelOneLiveMarketDataProvider`, `AngelOneWebSocketConnectionManager`,
  `JavaNetAngelOneWebSocketClient`, `rust/angel-decoder`, `AngelOneInstrumentProvider`, and
  `AngelOneScripMasterParser`, all present in current source.
- `../S1_PROVIDER_CAPABILITY_MATRIX.md` additionally states "no live Dhan WebSocket adapter
  exists" — contradicted by `DhanLiveMarketDataProvider`, `DhanWebSocketConnectionManager`, and
  `JavaNetDhanWebSocketClient`.
