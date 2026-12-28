# Angel One (SmartAPI) Integration Reference

Status: **Implemented live-feed adapter + instrument master, disabled by default, live-verified
status = unverified, and cannot become the active live broker under current policy even if
enabled.** There is **no historical data integration** for Angel One in this codebase.

## 1. Capabilities summary

| Capability | Status | Evidence |
|---|---|---|
| Auth (loginByPassword + TOTP) | Supported | `AngelOneAuthServiceImpl.java` |
| Live WebSocket connection/session management | Supported (code-level), **not live-verified** | `AngelOneWebSocketConnectionManager`, `JavaNetAngelOneWebSocketClient` |
| Live binary tick decoding (LTP/Quote/Snap Quote) | Supported, **in Rust, not Java** | `rust/angel-decoder/src/decoder.rs` |
| 20-level market depth (mode 4) | **Not decoded** | Rust decoder explicitly skips mode 4 |
| Historical REST data | **Not implemented at all** | No `AngelOne*.java` under `historical` package; `AngelOneLiveMarketDataProvider.capabilities().historicalDataSupported()` is `false` |
| Instrument master (scrip master JSON) | Supported | `AngelOneInstrumentProvider`, `AngelOneScripMasterParser` |
| Can be the active live broker today | No. The active universe is limited to approved Kite and Dhan routes | Live provider selection |

## 2. Authentication flow

`AngelOneAuthServiceImpl` (`../../src/main/java/com/marketdata/auth/service/AngelOneAuthServiceImpl.java`):
1. Validates configured `api-key`, `client-code`, `pin`, `totp-secret` are present.
2. Builds the request body: `clientcode`, `password` (the configured PIN), and a freshly generated
   `totp` (via `TotpGenerator`), then `POST`s to
   `/rest/auth/angelbroking/user/v1/loginByPassword` against the configured `api-base-url`.
3. `baseHeaders()` adds JSON content headers, `X-UserType`, `X-SourceID`, the configured tracking
   headers (`X-ClientLocalIP`, `X-ClientPublicIP`, `X-MACAddress`), and `X-PrivateKey` (the API
   key).
4. A response is accepted only on HTTP 200 with `status=true` and a complete `data` object
   containing all three tokens (JWT, refresh token, feed token); any `Bearer ` prefix is stripped
   from the JWT.
5. The resulting session is stored **in memory only** — `AngelOneSession`
   (`../../src/main/java/com/marketdata/auth/service/AngelOneSession.java`) is an in-memory record
   held in an `AtomicReference` inside `AngelOneAuthServiceImpl`. **Unlike Kite, there is no
   database/repository persistence of Angel One tokens.**

**TOTP**: `TotpGenerator` (`../../src/main/java/com/marketdata/auth/service/TotpGenerator.java`)
implements RFC 6238 directly using JDK `Mac`/`HmacSHA1` (30-second counter window, dynamic
truncation, 6 digits) and decodes the Base32 `totp-secret` itself — **no external TOTP library
dependency**.

**Session expiry**: `nextMidnightIst()` sets the session's expiry to the next midnight in
`Asia/Kolkata`, matching Angel One's documented "valid until midnight" session semantics.
`currentSession()`/`getOrCreateSession()` only consider a session usable before that expiry; a
`refresh()` method exists (calls `generateTokens` with the refresh token) but the normal flow
obtains a session via `getOrCreateSession()`, which re-logs-in rather than auto-refreshing.
`getOrCreateSession()` suppresses repeated login attempts for 60 seconds after a failure (no
automatic retry loop). A WebSocket handshake rejection (HTTP 401) invalidates the cached session
(`AngelOneWebSocketConnectionManager.onHandshakeRejected()`), forcing a fresh login on next use.

### Configuration properties (`marketdata.provider.angel-one.*`)

| Property | Env var | Default | Purpose |
|---|---|---|---|
| `live-feed-enabled` | `ANGEL_ONE_LIVE_FEED_ENABLED` | `false` | Master gate for the live adapter and startup instrument sync |
| `api-key` | `ANGEL_ONE_API_KEY` | — | SmartAPI app key (`X-PrivateKey` header) |
| `client-code` | `ANGEL_ONE_CLIENT_CODE` | — | Trading client code |
| `pin` | `ANGEL_ONE_PIN` | — | Login PIN |
| `totp-secret` | `ANGEL_ONE_TOTP_SECRET` | — | Base32 TOTP secret from Angel One's "Enable TOTP" page |
| `api-base-url` | `ANGEL_ONE_API_BASE_URL` | `https://apiconnect.angelone.in` | REST base URL |
| `websocket-url` | `ANGEL_ONE_WEBSOCKET_URL` | `wss://smartapisocket.angelone.in/smart-stream` | Live feed endpoint (SmartAPI Streaming 2.0) |
| `max-websocket-connections` | `ANGEL_ONE_MAX_WEBSOCKET_CONNECTIONS` | `1` | Angel One's documented cap is 3/client code |
| `max-tokens-per-connection` | `ANGEL_ONE_MAX_TOKENS_PER_CONNECTION` | `1000` | Angel One's documented cap is 1000/session |
| `subscription-mode` | `ANGEL_ONE_SUBSCRIPTION_MODE` | `QUOTE` | `LTP`(mode 1) / `QUOTE`(mode 2) / `SNAP_QUOTE`(mode 3, OI + best-5 depth) |
| `instruments-url` | `ANGEL_ONE_INSTRUMENTS_URL` | `https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json` | Scrip master JSON source |
| `client-local-ip` / `client-public-ip` / `mac-address` | `ANGEL_ONE_CLIENT_LOCAL_IP` / `_PUBLIC_IP` / `_MAC_ADDRESS` | `127.0.0.1` / `127.0.0.1` / `00:00:00:00:00:00` | SmartAPI-required tracking headers on REST calls |

## 3. Live WebSocket protocol and binary tick decoding

`JavaNetAngelOneWebSocketClient` (`../../src/main/java/com/marketdata/connectivity/websocket/JavaNetAngelOneWebSocketClient.java`):
- `connect()` sends `Authorization: Bearer <jwt>`, `x-api-key`, `x-client-code`, `x-feed-token`
  headers on the WS upgrade request (the SmartAPI REST tracking headers are **not** sent on the
  WS handshake — only on REST calls via `baseHeaders()`). HTTP 401 publishes
  `AngelOneHandshakeRejectedEvent`.
- `buildRequestMessages()` groups tokens by exchange type and batches at **≤50 tokens per
  subscribe/unsubscribe message**.
- `sendHeartbeat()` sends a text `"ping"` frame on a schedule; `AngelOneWebSocketFrameListener`
  recognizes text `"pong"` and records activity for text/binary/ping/pong frames.
- `AngelOneWebSocketConnectionManager` creates as many connections as configured, allocates
  subscribed tokens across them up to `max-tokens-per-connection`, throws when aggregate
  configured capacity is exhausted, and replays subscriptions after reconnect.

### No Java-side tick decoder — decoding lives in Rust

`AngelOneWebSocketFrameListener` (`../../src/main/java/com/marketdata/connectivity/websocket/AngelOneWebSocketFrameListener.java`)
reassembles bounded binary messages (65,536-byte cap) and **forwards complete messages to the Rust
bridge under provider ID `angel_one`**; it explicitly documents that there is no Java Angel One
decoder. Failed forwards are counted and dropped, not locally decoded as fallback. Text JSON error
frames are logged/counted and routed to the error handler.

The actual binary decoding is implemented in Rust: `../../rust/angel-decoder/src/decoder.rs`,
`decode_packets()`, little-endian, covering the three documented SmartAPI Streaming 2.0 modes:

| Mode | Name | Packet length | Fields |
|---|---|---|---|
| 1 | LTP | 51 bytes | mode(0), exchange type(1), 25-byte token(2–27), sequence(27–35), exchange timestamp(35–43), LTP(43–51) |
| 2 | Quote | 123 bytes | LTP fields + last-traded qty, volume, OHLC |
| 3 | Snap Quote | 379 bytes | Quote fields + OI + 10×20-byte best-five depth entries (5 buy / 5 sell) |
| 4 | Depth (20-level) | — | **Not decoded** — deliberately unsupported |

Currency-segment prices use a separate scale, rounded to the shared paise representation used
elsewhere in the pipeline. The decoder's layouts are derived from vendor docs/SDK — this is
**not evidence of live-feed verification** per the class's own documentation and the broader
provider-capabilities statement (see §5).

## 4. Historical data

**No Angel One historical data client exists.** No `AngelOne*.java` files were found under
`src/main/java/com/marketdata/historical`, and `AngelOneLiveMarketDataProvider.capabilities()`
reports `historicalDataSupported=false`. Any Angel One historical-API endpoint descriptions in
other project documents describe vendor capability/feasibility research only, not an implemented
client in this repository.

## 5. Activation status and the fixed live-broker policy

- `AngelOneLiveMarketDataProvider` is a Spring `@Component` implementing `LiveMarketDataProvider`
  and is **automatically discovered** by `LiveProviderRegistry`
  (`../../src/main/java/com/marketdata/connectivity/provider/LiveProviderRegistry.java`, which
  has no hard-coded provider allowlist — any `LiveMarketDataProvider` bean registers itself under
  its own `providerId()`, here `angel_one`).
- `capabilities()` reports `liveMarketDataSupported=false` (not `historicalDataSupported`-only) —
  i.e. even the **live** feed is self-reported as unverified/not-production-ready, with
  documented notes that it is "implemented and offline unit-tested but not verified against Angel
  One with live credentials." No `TODO`/`UnsupportedOperationException` stubs were found in the
  inspected adapter/client code — it is a complete, concrete implementation, just unverified.
- `instrumentMasterSupported=true` — the scrip-master pipeline is independent of live-feed
  verification and does function.
- **Critical distinction**: even if `live-feed-enabled=true` is set and Angel One's own connection
  manager successfully starts, the **generic live ingestion/persistence/correction pipeline's
  provider identity is still fixed to Kite** by
  `LiveMarketDataProvider.current()` → always `ProviderName.KITE`
  (`../../src/main/java/com/marketdata/instrument/canonical/LiveMarketDataProvider.java`). Angel
  One cannot become "today's live broker" for the shared pipeline without an explicit, separate
  code change to that policy class — enabling the flag alone does not do it.
- Dhan has a separate, explicitly enabled JVM gateway. Angel One is outside the approved universe.

## 6. Instrument master

- `AngelOneInstrumentProvider` (`../../src/main/java/com/marketdata/instrument/provider/AngelOneInstrumentProvider.java`)
  downloads the configured scrip-master JSON (`instruments-url`) as a stream.
- `AngelOneScripMasterParser` (`../../src/main/java/com/marketdata/instrument/angelone/AngelOneScripMasterParser.java`)
  streams the JSON array, maps supported rows into Angel One instrument keys + canonical
  attributes, and skips unsupported exchanges/instrument types and non-numeric tokens.
- `AngelOneInstrumentMappingSyncService` (`../../src/main/java/com/marketdata/instrument/angelone/AngelOneInstrumentMappingSyncService.java`)
  registers mappings under `ProviderName.ANGEL_ONE`; startup sync is gated by
  `live-feed-enabled`. `ProviderInstrumentMappingSyncScheduler` also runs a daily Angel One sync.
  This means older documentation claiming "zero Angel One code"/"no instrument master" is
  **stale**.

## 7. Error handling and connection health

- `AngelOneConnectionStateManager` (`../../src/main/java/com/marketdata/connectivity/angelone/AngelOneConnectionStateManager.java`)
  scopes connection-state events to Angel One.
- `AngelOneExchangeType` maps exchange codes/segments; `AngelOneInstrumentKey` represents
  exchange + numeric token/composite token.
- `AngelOneHandshakeRejectedEvent` carries connection, status, and error message for a rejected
  WebSocket handshake (HTTP 401), which also invalidates the cached auth session.
- Reconnect/backoff uses the same shared `ReconnectManager`/`ReconnectPolicy` infrastructure as
  Kite and Dhan.

## 8. Relevant tests

- `../../src/test/java/com/marketdata/auth/service/AngelOneAuthServiceImplTest.java`
- `../../src/test/java/com/marketdata/connectivity/websocket/AngelOneWebSocketFrameListenerTest.java`
- `../../src/test/java/com/marketdata/connectivity/provider/AngelOneLiveMarketDataProviderTest.java`
- `../../src/test/java/com/marketdata/connectivity/manager/AngelOneWebSocketConnectionManagerTest.java`
- `../../src/test/java/com/marketdata/connectivity/angelone/AngelOneProtocolTypesTest.java`
- `../../src/test/java/com/marketdata/instrument/angelone/AngelOneScripMasterParserTest.java`
- `../../src/test/java/com/marketdata/instrument/angelone/AngelOneInstrumentMappingSyncServiceTest.java`
- `../../src/test/java/com/marketdata/instrument/angelone/AngelOneInstrumentMappingSyncServiceSnapshotTest.java`

These are repository unit-test counts; they do not constitute live-feed/live-credential
verification.

## 9. Runtime verification status

No Docker-runtime or live-credential verification evidence for Angel One was found in
`../service-1-phase5/EXECUTION_TRACKER.md` or `../service-1-phase5/SESSION_EVIDENCE_SUMMARY.md`.
Verification to date is unit/code-level only, matching the adapter's own self-reported
`liveMarketDataSupported=false` capability note.

## 10. Known issues / open items

- Angel One cannot act as the live broker for the shared pipeline even when enabled, due to the
  fixed `LiveMarketDataProvider.current()` policy — this is a deliberate, documented design
  decision, not a bug, but should be made explicit to anyone enabling the flag expecting live
  ingestion to switch providers.
- No Java-side binary tick decoder exists; Angel One live ticks depend entirely on the Rust
  sidecar bridge being enabled and healthy (`marketdata.rust-sidecar.enabled: false` by default).
- 20-level depth (mode 4) is not decoded at all.
- No historical data integration exists for Angel One at any level (client, interface
  implementation, or stub).
- `../S1_PROVIDER_CAPABILITY_MATRIX.md` and `../service-1-phase4/PHASE_4_PROVIDER_CAPABILITY_MATRIX.md`
  claiming "zero Angel One code" are **materially stale** relative to current source and should be
  corrected or retired to avoid confusing future readers.
- No live-credentialed runtime verification has been performed against Angel One's production
  endpoints; the adapter remains unit-tested/code-level only.
