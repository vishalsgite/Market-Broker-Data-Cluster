# Kite Connect (Zerodha) Integration Reference

Status: **Active, fixed live broker** for this service. `LiveMarketDataProvider.current()`
(`../../src/main/java/com/marketdata/instrument/canonical/LiveMarketDataProvider.java`) hardcodes
`ProviderName.KITE` as the single live-broker policy — regardless of which other providers are
enabled, every generic live-path component (publishing, persistence, quarantine, candle
correction) currently attributes live ticks/candles to Kite. Historical ingestion is
provider-selectable independently via `marketdata.provider.historical-selection` (default `kite`).

## 1. Capabilities summary

| Capability | Status | Evidence |
|---|---|---|
| Live WebSocket market data | Supported, active | `KiteLiveMarketDataProvider` reports `liveMarketDataSupported=true` |
| Historical REST data | Supported, active (default historical provider) | `KiteHistoricalClientImpl.java` |
| Instrument master | Supported | `KiteInstrumentProvider`, `KiteInstrumentMappingSyncService` |
| Market depth (5-level) | Supported, live only (184-byte FULL and 188-byte compatibility) | `KiteBinaryPacketDecoder.parseMarketDepth` |
| Open interest (live) | Supported for F&O (full packets) | `KiteBinaryPacketDecoder.parseFullPacket` |
| Open interest (historical) | Supported via `fetchOpenInterest` flag | `KiteHistoricalClientImpl` |
| Multiple simultaneous live sockets | Not exercised in config | `max-websocket-connections: 1` |
| Automatic token refresh | **Not supported** — requires a fresh login (`request_token` flow) each expiry | BSS requires fresh manual login after expiry |

## 2. Broker Session Service

The [Broker Session Service](https://github.com/vishal-gite/broker-session-service) owns Kite login, exchange, encrypted storage, validation and revocation. S1 polls the v1 contract with its own bearer, checks the configured owner, Kite account, application and API key, and caches the authorized generation within the published and local deadlines. The WebSocket manager reconciles locally on startup, rotation and withdrawal. S1 retains its independent historical adapter and market-data sockets.

Register BSS's HTTPS `/callback/v1/kite` using the owner runbook. The former S1 `/api/v1/auth/kite` routes are retired. Kite expiry uses 06:00 India time the next day. Follow the [BSS manual-login procedure](https://github.com/vishal-gite/broker-session-service/blob/main/docs/OPERATIONS.md#manual-login) and the [S1 settings](../09-operations/CONFIGURATION_REFERENCE.md#broker-session-client).

| Setting | Default | Purpose |
|---|---|---|
| `KITE_API_KEY` | Required | Expected public Kite application key |
| `KITE_WS_CONNECTIONS` | 1 | S1 sockets within the BSS allocation |
| `marketdata.provider.kite.max-tokens-per-connection` | 3000 | Per-socket instrument capacity |
| `marketdata.provider.kite.historical-api-enabled` | true | Historical adapter entitlement switch |
| `marketdata.provider.kite.historical-max-requests-per-second` | 3 | Historical rate limit |

## 3. Live WebSocket protocol and binary tick decoding

Client: `JavaNetKiteWebSocketClient` (`../../src/main/java/com/marketdata/connectivity/websocket/JavaNetKiteWebSocketClient.java`),
implementing `KiteWebSocketClient` (`../../src/main/java/com/marketdata/connectivity/websocket/KiteWebSocketClient.java`).
Connects over Java's `HttpClient` WebSocket API using Kite's `binary` subprotocol.

Subscription control messages (JSON text frames):
```
{"a":"subscribe","v":[<instrument_token>, ...]}
{"a":"unsubscribe","v":[<instrument_token>, ...]}
```
`WebSocketFrameListener` (`../../src/main/java/com/marketdata/connectivity/websocket/WebSocketFrameListener.java`)
notes Kite sends **no formal subscribe/unsubscribe acknowledgement**; successful subscription is
inferred only from subsequent tick flow.

### Binary packet decoding — `KiteBinaryPacketDecoder`

`../../src/main/java/com/marketdata/ingestion/parser/KiteBinaryPacketDecoder.java` decodes the raw
binary frame (big-endian). Frame structure: a 2-byte packet count, followed by that many
sub-packets each prefixed with a 2-byte length. Sub-packet type is resolved by **byte length**:

| Length (bytes) | Type | Fields decoded |
|---|---|---|
| 8 | LTP | `instrumentToken`, `lastPrice` only |
| 28 | Index quote | LTP, OHLC, raw change (no volume/OI; indices don't trade) |
| 32 | Index quote + exchange timestamp | Same as above + `exchangeTimestamp` |
| 44 | Quote | LTP, last qty, avg price, volume, buy/sell qty, OHLC |
| 184 | Full (no OI tail growth) | Quote fields + OI + OI day high/low + exchange timestamp + 5×5 market depth |
| 188 | Compatibility only (4 opaque bytes retained) | Same as 184-byte full packet |

Full-packet layout (184/188 bytes), per the documented wire layout in the decoder's Javadoc:
bytes 4–43 quote fields, 44–47 last-traded timestamp (epoch seconds), 48–59 OI/OI-high/OI-low,
60–63 exchange timestamp (epoch seconds; normalization labels a valid last-trade fallback separately), 64–183
market depth (5 bids + 5 asks, 12 bytes each: qty(4) + price-paise(4) + order-count(2) + 2 bytes
padding consumed and discarded). In the active NIFTY scope, price fields are integer **paise** (last price, OHLC, depth
prices) and are converted to rupee `BigDecimal` by a downstream normalizer, not the decoder itself.
The decoder deliberately re-tags any full packet carrying OI as `RawTickType.FULL_OI` so downstream
normalization always preserves OI regardless of the original 184/188-byte distinction.

Under the [v3 protocol](https://kite.trade/docs/connect/v3/websocket/) index change is an int32. Do not substitute the SDK percentage. Use wireObservation.fields.packetLength for shape. Currency scales follow the SDK segment split. Validate non-deployed segments independently.

Decoder tests: `../../src/test/java/com/marketdata/ingestion/parser/KiteBinaryPacketDecoderTest.java`.

### Connection limits

Kite allows up to three concurrent sockets per API key and 3000 instruments per socket. BSS pins allocations for the shared application. Configure the S1 registry within the slots assigned to its authenticated service identity. S1 serializes replacement handshakes and requires a peer close or definitive failed upgrade before reusing a slot. Follow the BSS socket recovery procedure after an ambiguous closure or a crash. [Kite WebSocket documentation](https://kite.trade/docs/connect/v3/websocket/)

### Reconnect / health

Shared (not Kite-specific) infrastructure: `../../src/main/java/com/marketdata/connectivity/reconnect/ReconnectManager.java`
and `ReconnectPolicy.java`, driven by `marketdata.health.reconnect-backoff-min` (`500ms`),
`reconnect-backoff-max` (`10s`), and `reconnect-max-attempts` (`0`, intended as unlimited —
confirm exact semantics in `ReconnectPolicy` before treating as a hard guarantee).
`ConnectionHealthMonitor`/`HeartbeatMonitor` (same `connectivity` package) track staleness via
`marketdata.health.stale-tick-threshold` (`15s`).

## 4. Historical data

Client: `KiteHistoricalClientImpl` (`../../src/main/java/com/marketdata/historical/client/KiteHistoricalClientImpl.java`),
selected when `marketdata.provider.historical-selection=kite` (the default). `fetchHistoricalData()`:
1. Checks `historical-api-enabled`.
2. Acquires a permit from `HistoricalRateLimiter` (reads `historical-max-requests-per-second: 3`).
3. Converts the requested instants to Kite's date format.
4. Uses the current BSS credential for `GET /instruments/historical/{instrument_token}/{interval}`, preserving Kite's timestamp, continuous and OI parameters. The SDK's `HistoricalData` parser supplies the same candle mapping.
5. Converts broker and network errors to `HistoricalClientException`. A typed token rejection is scoped to the generation used for that request.

Date-range chunking is handled by shared infrastructure, not Kite-specific:
`HistoricalDateChunker.partitionIntoChunks()` (`../../src/main/java/com/marketdata/historical/chunk/HistoricalDateChunker.java`)
and `DateWindowValidator.java`, bounded by `marketdata.historical.backfill.max-chunk-days: 60`.
Supported intervals are enumerated by `HistoricalInterval` — treat that enum as the authoritative
list rather than assuming full parity with Kite's documented interval set.

### Known historical limitations (per prior capability-matrix docs, re-verify before relying on)

`../HISTORICAL_PROVIDER_CAPABILITY_MATRIX.md` and `../HISTORICAL_PROVIDER_GAP_AND_ALTERNATIVES.md`
flag these as gaps for Kite historical data — **unverified / inherited from prior documentation**,
not re-confirmed against a live Kite account in this pass:
- Historical option-chain snapshots (multi-strike depth over time) are not available via the
  standard candle API.
- Historical order-book depth is not available (Kite's historical API only returns OHLCV(+OI)
  candles).
- Corporate-action-adjusted historical series and historical lot-size changes are not modeled.

## 5. Instrument master

- `KiteInstrumentProvider` (`../../src/main/java/com/marketdata/instrument/provider/KiteInstrumentProvider.java`)
  is the Kite-specific `InstrumentProvider` implementation feeding the shared instrument-master
  pipeline (`InstrumentMasterServiceImpl`, `StreamingCsvInstrumentParser`, `InstrumentMasterScheduler`).
- `KiteInstrumentMappingSyncService` (`../../src/main/java/com/marketdata/instrument/kite/KiteInstrumentMappingSyncService.java`)
  syncs Kite instruments/derivatives into canonical instrument mappings via
  `CanonicalInstrumentMappingService`, and can record snapshots.
- The exact Kite instrument-dump CSV URL and refresh cadence were not independently confirmed in
  this pass — verify directly in `KiteInstrumentProvider` before stating a specific URL/schedule
  as fact.

## 6. Error handling and verification

Historical retries retain the existing rate and backfill policies. WebSocket retries use `ReconnectManager` and its configured backoff. The S1 client withholds a credential on a confirmed rejection or expiry. BSS handles temporary profile failures and revocation outcomes. See [the extraction inventory and verification boundary](../07-implementation/BROKER_SESSION_EXTRACTION.md) and [the BSS verification ledger](https://github.com/vishal-gite/broker-session-service/blob/main/docs/VERIFICATION.md). The original live qualification and open gates appear in [implementation status](../01-overview/IMPLEMENTATION_STATUS.md#current-release-boundary).

## Configurable live universe

Under `marketdata.subscription.selection.universe`, configure the derivative
`underlyings`, corresponding `spot-symbols` map and `benchmark-symbols`.
Both selectors include every configured underlying's mapped spot in their core
benchmark candidates. Use the benchmark list for additional context, including
India VIX. Candidate eligibility still depends on the active instrument master
and existing broker and selection limits. The map uses the resolved
instrument-master symbol and has no fixed provider token. The bundled defaults retain NIFTY, BANKNIFTY and India
VIX. Both legacy and adaptive selectors consume the same symbol map. The
market-date cutoff uses Asia/Kolkata. Live expiry authority and chain membership
remain tied to the applicable instrument and reference evidence.

A single configured live-gateway process runs the selection and socket
reconciliation. See the [gateway runbook](../09-operations/RUNBOOKS.md#single-live-gateway-and-historical-replicas).
