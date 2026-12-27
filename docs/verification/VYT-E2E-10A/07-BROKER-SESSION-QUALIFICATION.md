# BSS offline qualification

The two provider deployments used independent immutable bindings, simulated authorization, isolated stores and generation-specific grants. The Sentinel consumer is a contract fixture. QFAE, GMIE and live broker qualification remain outside this run.

## Service baseline and repairs

Baseline bda411d2091f7c61105bc6b8afad8f5b60342911. Packaged BSS SHA-256 `73e987cffd658d059d27287dbe1550d5808e9c1cb82ed4a401e1a02a5240df2b`. Java 21 clean Maven verification ran six tests in two suites with zero failures, errors or skips. All five prior identities are present. `KiteGatewayTest.conflictingExchangeIdentityCannotBeSelectedByFieldOrder` is new.

| ID | First observed divergence | Correction | Final evidence |
|---|---|---|---|
| 10A-BSS-01 P0 | KiteGateway.send trusted the last of two conflicting account values in a synthetic success. One of four Kite tests failed. | Reject duplicate JSON members and trailing content before interpreting success. | Exact Java regression plus live-process loopback exercise. Ambiguous exchange remains unknown. |
| 10A-BSS-02 P1 | Twenty simultaneous recheck hints caused eight validations on the prior jar because a joined row could remain stale after waiting for the scope lock. | SessionStore.lock takes the singleton first and reads a new joined snapshot under READ COMMITTED. | Same timing barrier. One profile validation and one new revision. G1 identity unchanged. |

Nine packaged groups exercised 45 launches including 16 expected startup refusals. The request helper recorded 558 HTTP results. Redaction assertions found zero exposed synthetic markers. These figures are independent of Maven method counts. The populated V1 to V2 upgrade retained encrypted credentials, issuer state, intents, current and historical binding, three allocations and a live claim. A history socket claim received 409. The Sentinel fixture followed G2. Four additional Python contract tests passed.

## Earlier executable cohorts

The preliminary MBDC package 744c28118c8a620c18f702c656819858f09e689dafd357a14ae51f99ff31ea5a and pre-queue-fix package 139780056a24838ba12c5ef1555d8489800273f5f0a3b0c54d638381be1bf01b each passed acceptance and recovery. Their distinct R6 to R8 digests were 2c2d64f392a7fe3a1203cf0438013ee491f4ce03dd14aaf20a665d701bb2a134 and 67df2c5ce06f9628c8b1d1e1f21be476fa4bb813e022e2db8b2d7ba0292b56cf. Each digest belongs only to its own before/after restart. The release pair is reported separately below.

## Cross-service checks

* H04 and H05 used opposite historical credentials during approved JDK feed delivery. Dhan CE close 11, volume 100 and OI 0 survived while Kite received its synthetic LTP. Kite close 102, volume 45 and OI 123 survived while Dhan stored 112.50. Both history principals were denied live allocation.
* H12, H13 and H25 preserved independent expiry and account-wide Dhan denial under 806. A new token did not restore the denied data path. A closed Dhan deployment and a later closed Kite deployment lost local authority independently. Restoration in reverse order reused exact session IDs. One retired callback per provider was ignored. Delayed 98 lost to 102 and a valid 103 won after replacement.
* Real one-slot and two-slot grants exercised the extra-channel refusal and all fifty ordered depth identities. Fifty-one was refused before activation. Separate four- and five-slot fixtures included auction and 200-level peers. None of these proves paid account entitlement.
* Four rotations during an intentionally paused publication schedule produced 15,250 accepted SQL and committed Kafka observations after drain and four separately rejected retired callbacks. The 300, 700, 1000 and 500-plus-burst windows each comprised two three-second offers around a rotation. The eight SQL samples near three seconds were 780, 900, 1190, 1540, 1200, 1600, 1550 and 1500. They do not establish sustainable capacity.

The SQL cut samples above are from the portable repeat. The load report preserves the first attempt with its own timing. Neither set should be added to the other.

## Local evidence

Use `bss/results.jsonl`, `bss/inventory.json`, `bss/defects.json`, `bss/origBurst/timeline.jsonl`, `bss/beforeKite-reports`, the selected timeline groups, `bss/upgradeFinal/execution.log`, `bss/accept3/fixture-output/acceptance.jsonl`, `bss/rec2/fixture-output/recovery/acceptance.jsonl`, `bss/portable1/*/driver.log` and selected local `bss/qualify` probes. Timelines and raw reports remain local. For reproducible commands see the BSS `docs/VERIFICATION.md`.

## Concurrent replacement

The Auth13 probe synchronized both exchanges at a loopback barrier. Each G1 was independent. Kite advanced to G2 while Dhan profile validation failed with 401. Three polls retained Kite live and historical permissions. Dhan credentials and socket claims stayed unavailable. A fresh authorized Dhan G2 restored four slots. Kite retained G2, both historical claims were denied and zero requests crossed origins.

SupplementProbe additionally forced two synthetic DH-901 denials. With JDK REST request-line logging, its marker detector covered application logs, the request lines, failure chains, health, meter identifiers, PostgreSQL, Kafka headers, keys and payloads. No marker was detected. A positive control verified the scan. The probe did not enable raw Authorization header or credential-bearing WebSocket URL logging.

## Post-correction offline package checks

The recovery and cutover suites used fresh, independent Docker Compose projects with their own test processes, databases, brokers, stores and loopback ports. Both scenarios used the packaged Kite BSS, packaged MBDC, synthetic provider and Sentinel contract fixture. Managed Dhan and dual-provider probes are separate evidence.

| Package | SHA-256 in both running application containers |
|---|---|
| BSS | `73e987cffd658d059d27287dbe1550d5808e9c1cb82ed4a401e1a02a5240df2b` |
| MBDC | `511d13e280181dc4510d702d9216ca64526e7e51bc013e2ef76d1159e010bcab` |

### Recovery PASS

The final release recovery suite exited zero and recorded ten checks in `recSettled/fixture-output/recovery/acceptance.jsonl` (SHA-256 `19fe92581c8f4dfeb7bd27e883e46a6eb6ac00e4009dc3fba472b8cc0b8f20b7`). RST, delayed closure, G2 pending upgrade and G3 pending suspension preserved the socket fence. No obsolete subscription or excessive request occurred. High-water was two.

Seven offers to MBDC yielded six writes. One offer had no socket and one reached a retired socket and was rejected. The other five expected normalized prices 125.00 through 125.04 matched SQL and committed Kafka. Sentinel received all seven separate offers. A single permitted historical request persisted one candle. The synthetic index timing sample used UTC, with 0.63398 ms offer to ingress and 4.247 ms ingress to emitted event. The committed consumer read was confirmed by 5276.323868 ms after that event, including CLI and harness overhead. This bounds read visibility only.

Shutdown held the unconfirmed G3 claim. After peer confirmation and fencing, MBDC, BSS, Sentinel fixture, PostgreSQL, TimescaleDB, Kafka and Redis restarted with retained state. The synthetic peer stayed available. No extra exchange was needed. The five prices, committed offsets and digest `59f71ebb89fe79a59c62000f82fb2d3b9ef1edcd22669cc36766b44bc2b88c49` matched before and after restart. The completed historical job and both distinct gaps remained visible.

### Acceptance PASS

`acceptSettled/fixture-output/acceptance.jsonl` contains 34 checks (SHA-256 `48bfb3f3ed8fefd06f7ccc6d14e308a4073768653f803c25b918ea2e88fd8c42`). Four callbacks produced one exchange. A competing intent returned 409. One synthetic instrument 421633 at 123.45 matched TimescaleDB and committed Kafka under canonical ID `af53e83d-4828-3838-8abb-a31f1311af36`. The separate approved history request used the expected session.

Two active sockets survived a bounded outage and closed at the extended outage deadline. Cold startup without BSS opened zero sockets. A competing owner, a stale release and a stale fence each received 409. Rotation preserved G2 against an earlier failed profile. Confirmed G2 rejection and G3 hard expiry each left zero sockets. The eight-route audit with two synthetic credential echo frames found zero exposed markers or prohibited calls. Rollback retained G9 without a legacy exchange.

Both final runs completed on the first attempt. Their scoped resources were removed. The checks reproduce the 34 acceptance and ten recovery checkpoints from earlier MBDC candidate `139780056a24838ba12c5ef1555d8489800273f5f0a3b0c54d638381be1bf01b`. These are fresh replacement runs, excluded from Maven totals. No unresolved implementation failure appeared in these fixtures. These checks establish isolated package compatibility after the candle reconstruction correction. The production-like rehearsal and independent candle values are separate obligations. No real provider or downstream deployment was involved.
