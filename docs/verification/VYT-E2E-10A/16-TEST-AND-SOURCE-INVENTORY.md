# Build, test and source inventory

## Exact inputs

| Service | Reviewed parent | Implementation commit | Inputs | SHA-256 of build-input list |
|---|---|---|---:|---|
| MBDC | 002fee7ed347c6b3f43b24682855687210029fe9 | [f73600082b5afd06141edd1cb40e52f5726f4901](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/f73600082b5afd06141edd1cb40e52f5726f4901) | 1,202 | 5234390f5a84f49e75bbc28ba0578aded426ffc60a4a19699e0ef65a7f2b1c8c |
| BSS | bda411d2091f7c61105bc6b8afad8f5b60342911 | [b8a4e219177e98dfa16d09574e530fa352e902cb](https://github.com/vishalsgite/broker-session-service/commit/b8a4e219177e98dfa16d09574e530fa352e902cb) | 21 | 26aebc70a1f0e2b7caeb1b089471b7fb7615b8804229bd10d8e642a7312fb610 |

For each service sort tracked paths starting with `src/`, `.mvn/`, `flink-datalake/src/` or `rust/`, plus root and Flink pom.xml. Hash LF-normalized bytes for each file. Hash the UTF-8 lines of lowercase hex, two spaces, slash-separated path and LF. Initial hashes were 5f8bd1c43ab645c9d8bb2b7a9087a2ebc194933db988a98e21cad6b86fdfda77 for MBDC (1,187 inputs) and 2eb97c486e367cf69396c0322001c90fd794b0ba5b96634b2312ed9fbc366a14 for BSS (20). This definition excludes verification drivers and documents. Their exact revisions are in Git.

MBDC packaged SHA-256 `511d13e280181dc4510d702d9216ca64526e7e51bc013e2ef76d1159e010bcab`. BSS packaged SHA-256 `73e987cffd658d059d27287dbe1550d5808e9c1cb82ed4a401e1a02a5240df2b`. Jar hashes identify the actual tested outputs. Rebuilding may change packaging timestamps.

## Scope and regressions

| Production and test scope | Files | Added lines | Removed lines |
|---|---:|---:|---:|
| MBDC main Java | 38 | 807 | 156 |
| MBDC Flyway | 1 | 5 | 0 |
| MBDC test Java | 47 | 3666 | 29 |
| BSS main Java | 2 | 9 | 2 |
| BSS test Java | 2 | 74 | 0 |
| BSS verification drivers | 14 | 2482 | 20 |

No default broker enablement, secret, deployment, Rust or Flink source change. V66 is additive. See the [register](03-DEFECT-REGISTER.csv) for affected classes, reasons and regression names. Additional rehearsal and incident probes live only under the verification directory. To list all source paths and deltas use `git diff --numstat <reviewed-parent> <implementation>`.

| Verification | Previous | Current passed | Suites | Added | Removed | Failed / errors / skipped |
|---|---:|---:|---:|---:|---:|---|
| MBDC clean | 1,392 | 1,485 | 231 | 93 | 0 | 0 / 0 / 0 |
| BSS clean | 5 | 6 | 2 | 1 | 0 | 0 / 0 / 0 |

Compared the multiset of exact Surefire XML class and case names, including repeated occurrences, to the archived 09-R1 main and 09 BSS reports. No removed or renamed occurrences, no new disabled tests and no interrupted final suite. Separate opt-in tests and helper invocations never contribute to clean counts. The final clean logs include deliberate test fault output. Child process writes can cause Surefire native-channel diagnostics. The XML identities and results were checked separately.

- The preliminary main run passed 1,478 of 1,478 before final shutdown, calendar and reference fixes. The next gated candidate ran 1,484 with one failure and one error. With the two timing fixture changes, the following run passed those checks and had two failures and two errors in other tests. Three fixtures received additional precondition checks. The four focused cases passed. Their full gated run then passed all 1,484 checks. The additional rehearsal exposed a separate candle queue issue and prompted the DAY-MAPPING regression and new build. The final command caps test heap at 1,800 MiB. See the [attempt history](04-BEFORE-AFTER-REMEDIATION.md). No production timeout or threshold changed.
- Fresh offline Rust workspace run, 127 passed, zero failed or ignored. Fresh Flink gate, 115 passed across 16 suites, zero failures, errors or skips. Source and shared archive contracts unchanged through final application checks. Linked native probes covered 28 frames, 36 distinct packets, nine deliberate retries and 45 committed reads. Native shadow is excluded from market authority.
- Packaged BSS, upgrade, recovery, consumer, cross-service, day, load and incident runs have separate denominators. See [07](07-BROKER-SESSION-QUALIFICATION.md), [12](12-MARKET-DAY-REHEARSAL.md) and [13](13-SUSTAINED-LOAD-RESULTS.md). Prior incident logs were re-read only. No historical loss count was folded into fresh success.

## Reproduce in isolation

Java 21.0.9, Maven 3.9.12 with the local offline cache, Docker 29.9.3, Python 3.12.10 with assertions enabled. Use private disposable test projects, local fixture images, no broker network access, no production credentials or inherited service overrides. Run heavy jobs separately. Commands from the respective repository roots follow.

```powershell
# BSS
mvn -o -B clean verify
if ($LASTEXITCODE) { throw 'BSS clean verification failed' }
$bss = (Get-ChildItem -LiteralPath target -Filter '*.jar' -File).FullName

# MBDC
mvn -o "-DargLine=-Xmx1800m -Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" "-Dphase9.bss=$bss" clean verify
if ($LASTEXITCODE) { throw 'MBDC clean verification failed' }
$v = 'docs/verification/VYT-E2E-10A'
$work = Join-Path $env:TEMP ("mbdc-case-" + [Guid]::NewGuid())
python -B "$v/rehearsal/run.py" outage "$bss" "$work/day"
if ($LASTEXITCODE) { throw 'Day fixture failed' }
python -B "$v/auth13/auth13.py" "$bss" "$work/exchange"
if ($LASTEXITCODE) { throw 'Managed exchange fixture failed' }
cargo test --manifest-path rust/Cargo.toml --workspace --locked --offline
```

The rehearsal also accepts `base`, `boundary` and `slots` in new directories. It uses the packaged MBDC application classes on the real Spring Boot test classpath. Only test orchestration and loopback routing are fixture-side. The separate BSS Compose checks use executable application jars. No fixture sets the host clock.

Additional instructions are in the [BSS drivers](https://github.com/vishalsgite/broker-session-service/blob/a1627817bb70687baaa6c0c75440fd03292a1cab/docs/VERIFICATION.md#phase-10a-offline-qualification), [session variants](sessions/README.md), [history and Flink](history/extra/README.md), [wire](wire/extra/README.md), [consumer probes](wire/downstream/README.md) and [workloads](13-SUSTAINED-LOAD-RESULTS.md). Bulky reports, source hashes, failed attempts and the two original-catalog imports remain in the owner’s local 10A audit directory.
