# Additional managed-session fixtures

These probes supplement the BSS `verification/run_cross.py` groups. Run them from the MBDC checkout root with a trusted, verified BSS checkout. Both Maven builds must be present, including MBDC test classes and local Surefire reports. Use Java 21 with `JAVA_HOME`, Python 3.11 or later, cached embedded PostgreSQL binaries and an isolated working environment. The test peers are local and synthetic.

```powershell
$dir = Join-Path $env:TEMP ("sessions-" + [Guid]::NewGuid())
python -B docs/verification/VYT-E2E-10A/sessions/run.py ../broker-session-service $dir all
```

Use a fresh private output directory each time. Replace `all` with one or more groups below or `compile` to check sources without launching services. The driver writes the source and jar digests in `inputs.json` and a local log per group. A failed assertion stops the driver. Keep application logs and temporary database files private.

`variants.py` reconstructs focused variants of four existing test fixtures in temporary storage. It checks SHA-256 after normalizing line endings, before and after changes. Source drift stops generation. No project sources or Maven output directories are written. The fourteen reconstructed and standalone sources matched their executed originals individually. They also compiled together on an isolated classpath with no prior helper classes. The qualification used the packaged BSS jar SHA-256 `73e987cffd658d059d27287dbe1550d5808e9c1cb82ed4a401e1a02a5240df2b`.

| Group | Original executable | Observed assertion |
|---|---|---|
| cold | ColdJoin | Both issuers unavailable, then empty. Distinct G1 identities, live 2+4 and history zero. Individual withdrawals and recovery, four-second consumer cutoff. |
| one, two | Ceiling | Gated JDK transport. Twelve ordinary identities accepted and 13 rejected. One slot refused extra depth. With two slots all 50 depth identities arrived in order and the plan rejected 51. Wrong consumer role rejected both ways. |
| four, five | BudgetBridge | Managed ordinary, 20, 200 and auction. Four or five concurrent peers, extra permit denied, none charged after peer closure. The fifth socket is a second 200 channel. Four delivery probes are separate from the socket count. G2 restored price 112.50 after four retired callbacks were fenced. |
| rotation | HistoryRotation | Fixed and rolling history under session changes, daily boundaries, 429 retry, issuer outage. Twelve request headers matched, no mixups. |
| chart | ChartBridge and ChartFetch | Dated chart approval, prior knowledge cutoff, identity transition, accepted fixed option and one archive effect. |
| grid | GridBridge and GridFetch | 375 returned rows with repeated slot 174 hiding missing slot 175 detected. Corrected schedule and 105-minute short request checked. |
| retry | RestartBridge and CheckpointFetch | Dropped validation response during backfill, old response withheld. G2 recovered the exact interval, one candle close 11, OI 123 and one archive obligation. |

The fixtures check controlled session and processing boundaries. They convey no live entitlement or actual product-capacity assurance.
