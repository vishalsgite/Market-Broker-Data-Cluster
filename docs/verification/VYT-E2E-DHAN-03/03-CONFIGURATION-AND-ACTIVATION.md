# Dhan controlled activation

No defaults activate Dhan. The existing Kite gateway, restricted manifest and historical role retain their established safeguards. Keep the deployed restricted profile unchanged. The selector below targets a separate, **isolated MBDC installation** with its own NIFTY-only configuration, topic, database and sole gateway. A Kite restricted manifest cannot authorize Dhan security IDs. A shared restricted deployment still needs a Dhan-qualified consumer manifest.

## Prerequisites

1. Confirm account access to each API with Dhan. The [plan list](https://dhan.co/support/platforms/dhanhq-api/what-are-the-available-api-subscription-plans-and-how-can-i-subscribe-to-them/) lists the Pro additions and the ordinary Data API features separately. Do not infer the entitlements of a specific account from the price.
2. Provision the standard service infrastructure and secrets per the [configuration reference](../../09-operations/CONFIGURATION_REFERENCE.md). Use V61 and provision the dedicated JSON topic with the site's Kafka security, replication and retention settings. Do not use the Kite tick topic. Ensure only one active gateway and no other processes using the same Dhan account budget. Confirm socket entitlements including CAS and depth.
3. Use Dhan's authorized access token and matching client ID via the existing manual credential mechanism. The reviewed BSS integration supplies Kite sessions only. Refresh rejected or expired credentials outside MBDC and restart using normal gateway fencing. Never enable diagnostic logging of WebSocket URIs or request headers.
4. Verify symbols, segment, index aliases, contract identities, lot and tick units from the dated compact master. Supply **all** required approved constituent symbols and a roster version. Explicitly select only the agreed NIFTY scope. The example uses placeholders, no broker identifiers. Equity and derivative depth entries must be eligible exact trading symbols within the selected roster. A contract-specific priority must be replaced as it expires.

## Example supplemental Spring YAML

Keep disconnected while preparing the settings. The sample enables four socket allocations only when both owner switches are explicitly supplied. Configure optional product lists and specialist lists as empty until each has been approved. Use client ID and token only through the deployment secret mechanism.

```yaml
marketdata:
  live:
    role: GATEWAY
  rust-sidecar:
    enabled: false
  historical:
    options:
      underlyings: [NIFTY]
  subscription:
    selection:
      universe:
        underlyings: [NIFTY]
        benchmark-symbols: ["NIFTY 50", "INDIA VIX"]
  provider:
    live-selection: ${MBDC_LIVE_SELECTION:KITE}
    dhan:
      live-feed-enabled: ${DHAN_LIVE_FEED_ENABLED:false}
      client-id: ${DHAN_CLIENT_ID:}
      access-token: ${DHAN_ACCESS_TOKEN:}
      max-websocket-connections: 1
      max-tokens-per-connection: 5000
      subscription-mode: FULL
      pro:
        spot: "<Dhan NIFTY index symbol>"
        context: "<Dhan India VIX symbol>"
        underlying: "<NIFTY derivative root>"
        constituent-version: "<approved roster version>"
        constituents: ["<approved constituent>", "<second constituent>"]
        futures: 2
        nearest-expiries: 2
        monthly-expiries: 1
        expiries: []
        strikes-below: 5
        strikes-above: 5
        selected-strikes-only: true
        standalone-depth: false
        socket-budget: 4
        depth20: ["<approved constituent>"]
        depth200: ["<eligible prioritized future>"]
        auction: ["<approved constituent>", "<Dhan NIFTY index symbol>"]
        side-validity: PT5S
        products: [LTP, OHLC, QUOTE, CHAIN, TECHNICAL, MOVERS, NEWS, COMPANY]
        chain-period: PT1M
        reference-period: PT15M
        indicators: [RSI_14, SMA_20]
        timeframe: "5"
        limit: 10
        topic: mbdc.dhan.observations.v1
```

For an authorized Dhan run select `MBDC_LIVE_SELECTION=DHAN` **and** `DHAN_LIVE_FEED_ENABLED=true`. The existing Kite API key remains required for Kite selection. Dhan live does not require the historical switch. Keep Rust, native shadow and Angel independent feed switches off. The account budget is an operator ceiling of at most five sockets across this installation. The plan counts ordinary sockets, one per 200-level symbol, one for up to 50 twenty-level symbols, and one for up to 100 CAS requests. Configure fewer if required. Prioritize by assigning the highest priority eligible symbols to the 200 list first. Overlapping or excessive allocations fail. No automatic entitlement probe or trading calls occur.

DhanReadiness reports selection, configuration, credential presence and unverified entitlement through the existing health infrastructure. This checks syntax and credential presence only. An invalid selected configuration can stop startup before health is available. Check actual session, subscriptions, missing legs, side ages and downstream receipts separately. The daily master refresh defaults to 08:10 IST (`pro.master-cron`). Each replacement retires the previous socket cohort. The gateway needs a valid spot price before adding the moving ATM window. Expiry selection uses the union of explicit dates, nearest valid dates and master M flags. New subscription messages are bounded to 100 instruments. Index subscriptions request ticker mode.

## Readback and recovery

`DhanGateway.quote` returns the latest received price packet for the current connection and verified mapping. Reselecting a dropped strike requires fresh price evidence. Inspect the receipt and last trade time (LTT) before use. Read separate OI and reference evidence through `DhanStore.history`. `DhanGateway.depth` exposes each fresh side independently, including its receipt. An empty side, stale side and a missing level must never be filled by an older snapshot. Treat dedicated books as per-side observations pending live confirmation of snapshot semantics. `DhanGateway.refreshSnapshots()` requests a coalesced refresh. Startup and reconnect also request snapshots. REST refresh cannot restore ticks.

```sql
SELECT product, count(*) AS rows,
       count(*) FILTER (WHERE topic IS NOT NULL AND acknowledged_at IS NULL) AS pending
FROM dhan_acquisition GROUP BY product ORDER BY product;

SELECT admission, delivery, canonical, evidence->'data' AS acquired
FROM dhan_acquisition WHERE product = 'CHAIN' ORDER BY admission DESC LIMIT 10;
```

Read original REST bytes from the RESPONSE row with the same source_id. Examine QUARANTINE separately. Record a coverage incident on transport failure, unconfirmed SQL, mapping failure or inaccessible evidence. Pending sends retry from SQL while the selected gateway owns the fence. A crash before SQL commit can leave an unrecoverable gap. A crash after Kafka acknowledgement can redeliver. Consumers must compare delivery IDs and evidence, keep revisions separate and honor `analyticsEligible=false`. Drain outstanding rows before switching providers. Use the established fenced recovery procedure after a crash. Switching provider leaves all evidence in place.

## Independent historical settings

For fixed history set `HISTORICAL_PROVIDER=dhan`, `marketdata.provider.dhan.enabled=true`, historical enabled and the authorized token. Supply DHAN_TIMESTAMP_UNIT (SECOND or MILLISECOND), DHAN_TIMESTAMP_EPOCH (UNIX_1970 or EPOCH_1980), DHAN_REQUEST_TIMEZONE, DHAN_INTRADAY_END_BOUNDARY (INCLUSIVE or EXCLUSIVE) and DHAN_HISTORICAL_MAX_REQUESTS_PER_SECOND (1 to 5). Verify actual epoch, unit, timezone and window evidence before choosing values. Preload the approved versioned `dhan_historical_instrument_mappings` and period authority. A freshly downloaded live roster cannot authorize past windows.

Separately set `DHAN_ROLLING_OPTION_ENABLED=true` for relative series. The existing POST `/api/v1/historical/rolling-options` and GET `/api/v1/historical/rolling-options/data` handle ingestion and retained retrieval. Use WEEK or MONTH, CALL or PUT on the vendor wire and the API's CE or PE contract, and ATM-relative selections. Keep this series separate from fixed instruments.

The rolling worker keeps its job boundaries and breaks each outbound request into windows of at most 30 days. Set `marketdata.provider.dhan.rolling-end-boundary` to EXCLUSIVE (default) or INCLUSIVE after confirming the provider's interpretation. Verify the returned side envelope, timezone, IV precision and required dataset against a short date range first. A wrong side, out-of-window row or unsupported precision fails the request. Do not combine rolling results with listed option bars.
