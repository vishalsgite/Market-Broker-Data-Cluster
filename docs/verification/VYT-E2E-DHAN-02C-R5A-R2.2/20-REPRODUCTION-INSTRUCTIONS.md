# Reproduction

Run on an isolated Windows host with a JDK 21 toolchain, Maven dependencies, Cargo's locked dependencies, a disposable Docker daemon with the existing TimescaleDB pg16 and Redis images, and Python 3. Use a fresh directory with no environment files or credentials. Do not point any service at real endpoints. The committed tests use disposable infrastructure. Ensure AC power, memory and disk headroom. Execute each step serially.

## Offline review

Check out this evidence commit in detached mode. From the repository root run

```powershell
$d = 'docs/verification/VYT-E2E-DHAN-02C-R5A-R2.2'
python -B "$d/verify.py"
```

The verifier needs Git history through the published R2.1 evidence commit. It checks the SHA-256 manifests, exact changed paths, prior test and decision multiplicity, red and corrected case rows, independent UUIDs, the complete synthetic roster digest, installed native coordinates, R2.1 quote traces, custody and mandatory Maven status. The hash for each file normalizes CRLF to LF. The source fingerprint hashes sorted lines of lowercase SHA-256, two spaces, relative path and LF. Inputs are the source trees, Rust workspace, Maven wrappers and POMs in the original convention. The change inventory covers implementation, tests and project documentation. The evidence checksum list covers every evidence file except itself. Extra untracked source is outside the published Git tree.

## Execution

Use the scripts in a separate PowerShell process with no live settings. `probes/java.ps1` preserves Maven output under an existing external scratch directory and refuses to reuse a stage name. The inherited R2 probe uses the same environment filtering. If script execution is restricted, run the underlying commands interactively without changing the host policy.

```powershell
$work = (New-Item -ItemType Directory -Path (Join-Path ([IO.Path]::GetTempPath()) ([guid]::NewGuid()))).FullName
$prior = 'docs/verification/VYT-E2E-DHAN-02C-R5A-R2'
powershell -NoProfile -File "$prior/probes/run.ps1" -Stage native -Work $work
powershell -NoProfile -File "$prior/probes/run.ps1" -Stage release -Work $work
powershell -NoProfile -File "$prior/probes/run.ps1" -Stage debug -Work $work
powershell -NoProfile -File "$d/probes/java.ps1" -Stage verify22 -Work $work
```

Exact commands inside the isolated execution environment

```powershell
Push-Location rust
cargo test --locked --offline --workspace
cargo build --offline --locked -p sidecar --release
cargo build --offline --locked -p sidecar
Pop-Location
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" clean verify
```

The final Maven command runs the Spring context, Redis, TimescaleDB, embedded PostgreSQL, Kafka, ownership and native lifecycle tests. The real native lifecycle tests build and execute debug sidecars. Flink had no module or contract change. Its 103 R2 results are retained and compared by identity, not counted as new runs. To focus Java execution, specify `-Tests` with the exact selector from [attempts](attempts.csv). This uses the same gates with `-Dtest=...` and the `test` goal.

## Counterexamples

1. In a new disposable detached materialization of `a808e7bc3b15aa536907eeabdf59c376cb7ca31b`, copy [the original test](before/MasterOverlapTest.java) to `src/test/java/com/marketdata/instrument/service/MasterOverlapTest.java`. Run the Java command with `-Dtest=MasterOverlapTest test` in place of `clean verify`. Expect a nonzero result. Compare the ten lines beginning with R22 MAP and the child count with [the recorded output](before/results.txt). No production file is changed in this control.
2. In a different disposable materialization of the R2.2 publication, use `git apply --unidiff-zero "$d/before/clock-counterexample.txt"` only for this control. The small patch restores the candidate writer before the canonical clock. Run `-Dtest=QuoteActivationTest test`. Expect R22 REBIND 99.00 and failure. The original candidate also predated the clock table. Its unused presence has no effect on the restored writer. The primary checkout must stay unchanged.
3. Run unchanged published code for the corrected tests. The wide fixture supersedes A after registration 501. The Spring fixture constructs three indices, EQ4 through EQ30000 and SYNCE. For each row Java asserts all applicable fields, then hashes ordered ASCII lines of token, vertical bar, UUID and LF. The Python program recomputes the expected strings without application output as input. Database sequence numbers have gaps on rollback. Compare their ordering, never their contiguity.

Intermediate attempt fingerprints were recorded at checkpoint time. Some focused runs overlapped source editing after compilation. Treat them as diagnostic attempts only. The final clean run used matching start and end inputs. Rust executions and retained Flink results are reconciled by identical module file contents. Local scratch paths, unrestricted service logs, environment details and generated build outputs are excluded.

## Attempt accounting

The [17 unsuccessful Java cases](failed-cases.csv) are the cases from their own attempted suites. Focused Maven runs can leave unrelated XML from an earlier run. Only suites present in each run log count toward that attempt. The final inventory comes from a clean verification with both integration gates enabled. The [Rust test summary](rust-results.csv) and [profile completion lines](rust-attempts.csv) identify the separately tested module. A local checkpoint helper initially ran from the Rust subdirectory after the successful Cargo test. Only record collection needed repeating from the repository root. There was no interrupted Rust test run.
