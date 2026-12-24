# Activation, external evidence and remaining work

## Operator procedure

Apply V62 then V63 through Flyway before running this revision. Stop earlier writers for the upgrade. Preserve all earlier runs, V10 rows and source evidence. A failed import must roll back. For an application rollback, suspend fixed chart acquisition and specification writes until all readers understand V62/V63. Leave both migrations and the recorded approvals intact. Restoring a pre-upgrade backup requires separate reconciliation of intervening observations.

1. Identify the applied Kite activation by version, local token and requested period in `kite_contract_vintage`. Inspect its immutable terms, approval window, run ID and mapping version. A pending or absent activation cannot authorize history.
2. Identify a completed Dhan V16 run for the same IST trading date from retained evidence. `DhanInstrumentMappingSyncService` captures the scrip on live download. For an independently enabled historical Dhan role, an explicitly configured `DHAN_HISTORICAL_MASTER_CRON` can record it without registering live subscriptions. It defaults to disabled. This captures the acquisition date only. A fresh file cannot restore missing earlier masters.
3. Validate the pair against the original reference material. Using the existing authorized database operator role, bind the parameters below per approved instrument, period and activation. Use an opaque reference to independently retained non-secret evidence. The database checks identity and completeness. It cannot authenticate the external source document.

```sql
SELECT approve_dhan_chart(:activation, :local_token, :dhan_run,
    :exchange_segment, :security_id, :chart_family,
    :valid_from_utc, :valid_to_utc, :evidence_ref);
```

The interval must fit one trading date and one activation. Submit exact microsecond timestamps with a UTC offset. Use IDX_I / INDEX, NSE_EQ / EQUITY or NSE_FNO / FUTIDX or OPTIDX for this scope. Check the same reference on retry. An incompatible second assignment to either key within that activation and day fails. Do not overwrite evidence or silently pick a conflicting key. Stop affected acquisition pending independent adjudication. This is an explicit approval workflow. V10 rows are not promoted automatically.

4. Resolve the entire requested range before submitting a job. Split only into independently valid periods. Even a daily request must have authority for its full interval. Missing midnight coverage, gaps or changed terms can prevent a daily or multi-session job. The Dhan adapter checks the latest same-day master before and after a fresh fetch. Replay of retained evidence is independent of that freshness check. Keep the previously required Dhan epoch, timezone and boundary configuration explicit.
5. For a gateway outage inspect the DhanGateway health details `master`, `rosterActive` and `nextAttempt`, the gateway owner and coverage, the snapshot run, V61 quarantine and unacknowledged rows. Restore the dependency for RETRY_PENDING. Address configuration, roster or mapping defects for CANDIDATE_REJECTED and submit a fresh scheduled candidate. Restore ownership or authorized credentials for AUTHORITY_UNAVAILABLE. Recovery never certifies earlier coverage. See [configuration](../../09-operations/CONFIGURATION_REFERENCE.md).

## Source limits

Primary sources reviewed 24 December 2026. No live data or credentialed endpoint was used.

- [Kite instruments](https://kite.trade/docs/connect/v3/market-quotes/) describe a current dump and token reuse. [Historical API](https://kite.trade/docs/connect/v3/historical/) describes daily continuous futures across expiries. The fixed adapter refuses continuous requests. [Zerodha developer guidance](https://forum.kite.trade/t/refresh-deletion-of-derivatives-historical-data/15206) limits expired-option retrieval. Archived identifiers alone cannot establish that a broker still serves a contract.
- [Dhan developer portal](https://docs.dhanhq.co/), [SDK chart client](https://github.com/dhan-oss/DhanHQ-py/blob/main/src/dhanhq/_historical_data.py), [vendor market-data reference](https://github.com/dhan-oss/dhanhq-skills/blob/main/skills/dhanhq/references/market-data.md) and [expired-options support](https://dhan.co/support/platforms/dhanhq-api/do-dhan-provides-expired-options-data-via-the-api-s/) distinguish fixed chart identifiers from rolling strike coordinates. Keep the series, expiry type, strike, leg, IV, OI and volume as supplied. No guarantee of fixed expired-option data, individual trades or historical order books follows from OHLCV.
- [NSE contract specifications](https://www.nseindia.com/products-services/equity-derivatives-contract-specifications), [expiry transition](https://nsearchives.nseindia.com/content/circulars/FAOP68747.pdf), [lot-size transition](https://nsearchives.nseindia.com/content/circulars/FAOP70616.pdf) and [futures tick review](https://nsearchives.nseindia.com/content/circulars/FAOP67135.pdf) show why a current convention is insufficient. Actual listed dates, holiday changes and contract terms require dated records. [NSE corporate actions](https://www.nseindia.com/products-services/equity-derivatives-corporate-actions-adjustments) and [NSE Indices constituent data](https://www.niftyindices.com/offerings/data-subscription) require independent source lineage. The existing membership API queries effective dates. A present roster or a late import cannot establish original knowledge.

## Downstream compatibility

The [QFAE shadow reader](https://github.com/vishalsgite/Quantitative-Financial-Analytics-Engine/blob/7031f001a1f75923cbd139f1b599b1cdd34fff54/src/main/java/com/qfae/ingestion/shadow/ShadowReferenceRefresh.java) sends observedAsOf to the batch specification endpoint and checks lot size and sourceObservedAt. The response shape is unchanged. Only MBDC ran here. No downstream consumption, historical membership interpretation or hybrid preference is certified.

## Decision for review

G24 and KI-69 remain partial for missing pre-activation authority, external reference completeness, unsupported aliases and genuine provider qualification. Missing source runs, unconfirmed quantity units or multipliers, missing historical member lists and earlier precision loss require external evidence. Do not manufacture them. Within one SQL microsecond distinct changed contract specifications cannot share the V41 unique key. The writer rejects the collision. Preserve the inputs and investigate any rejected activation.

Keep KI-106 and all earlier historical incidents open. Verify actual dated files, broker chart retention and boundaries, security ID continuity, holiday sessions, credentials, specialist entitlement, disconnect and resubscription with controlled authorization. No hybrid precedence, provider merging or automatic failover was introduced. Review of the two independent paths can proceed. Operational activation remains gated.
