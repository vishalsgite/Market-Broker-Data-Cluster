# VYT-E2E-02A.2d-R1

**Interval validation PASS for tested representations. KI-98 PARTIAL. Production BLOCKED.** The new read withholds even a financially correct bar until there is independent evidence for that exact local capture and revision. A five-input high of 105 never qualified. Recovery of the original 115 produced one correction. In the audited fixture, six inputs became eligible only after the receipt. Without that receipt even the corrected 115 remained diagnostic.

## Reconciliation

The original checkout and fetched main agreed at 29c465acc502190c7736e8e40a5a9b308c04c401. No pending staged, tracked or untracked work or divergence was found. The prior implementation was 1a9e8faa11a7d79570692c4fd814e670c2fda618. The 02A.2c publication a1d4debdd28a544e9c615106aac153fea327a677 and 02A.2c-R1 publication 39a88dc0739cd8d878f83fd5653d776f97a139c4 are ancestors. Baseline manifests for 02A.2c, 02A.2c-R1 and 02A.2d verified across 44, 51 and 62 files respectively. No previous package changed.

| Source | Inputs | Normalized SHA-256 of input manifest |
| --- | ---: | --- |
| Reviewed | 1144 | e7fa354678fd5f9018860b164a64661482910bbc6259cfbc4b9cf1e0c88d47cb |
| Initial tests on unchanged production | 1144 | f6ebf9db46a5ac11cc86396f1a72daafd9d92290d5d39efe02e1831d1ade573c |
| Implementation 2eeb4fea74e60524273692518b95f9d5bdfd636a | 1151 | d20fab78b360cbc331cf55dd7d2e838a0ab58e2475dd5db8a2ffca59ae3b50b1 |

The existing NIFTY-first deployment policy, contextual VIX, provider gates and disabled BANKNIFTY scope are unchanged. No production migration or broker connection was attempted. V60 is additive. The code commit contains 22 main Java files (+619/-48), seven standalone Flink Java files (+77/-14), one migration (+40) and four test files (+704). See [changed files](changes.csv).

## Regression status

| Fresh executions | Previous | Added | Passed |
| --- | ---: | ---: | ---: |
| Main | 1313 | 13 | 1326 |
| Flink | 111 | 4 | 115 |
| Rust | 122 | 0 | 122 |
| Total | 1546 | 17 | 1563 |

All 1546 historical occurrences matched by module, suite, case and occurrence. No missing, renamed, failed, errored or skipped test in the final runs. All 217 main and 16 lake suites executed tests. Rust's four documentation targets, publish_demo unit target and kite-decoder library unit target reported zero cases as before. The integration and parity cases are separate. No new disabled assertion, omitted gate or retained-only occurrence. [Inventory](tests.csv) records individual outcomes. [Attempts](attempts.csv) retains failed comparisons, development runs and the offline plugin retry. [Decisions](requirements.csv) keeps all 265 inherited decisions and adds 21 scoped rows.

## Review map

* [Interval contract and counterexamples](02-INTERVAL-CONTRACT.md)
* [Acquisition and eligibility](03-COVERAGE-AND-ELIGIBILITY.md)
* [Financial results, integration and outstanding limitations](04-VERIFICATION-AND-GAPS.md)
* [Offline audit and independent reproduction](05-REPRODUCTION-AND-HANDOFF.md)

This evidence is for independent review. No subsequent phase or production activation is authorized by these results.
