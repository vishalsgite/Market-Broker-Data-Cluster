# Resource measurements

Windows, Java 21.0.9, Core i7-1355U, 12 logical processors. These are local synthetic process measurements alongside other verification work. They include setup of mocks in the candle case and Mockito invocation recording in the route cases. Test classes were common. The R1 production classpath came from a separate build checked against R1 inputs. The R2 classpath came from the reviewed workspace. [Samples](results/cost.txt) include p50, p95 and p99 in nanoseconds plus current-thread allocated bytes. Each process warmed up for one quarter of the sample count. Three fresh JVM samples per revision were run in alternating order. Small samples do not establish tail bounds.

| Operation | Measured per process | R1 median of p50 ?s | R2 median of p50 ?s | Median allocated bytes R1 ? R2 |
|---|---:|---:|---:|---:|
| Bound L1 read | 50000 | 0.4 | 0.4 | 280 ? 280 |
| New buffer and four updates crossing minute | 2000 | 140.8 | 77.0 | 114575 ? 81866 |
| Normalization through controlled immediate ack | 1000 | 367.9 | 421.6 | 69583 ? 69997 |
| Return pending, later complete | 100 | 274.9 | 254.1 | 54100 ? 51502 |
| Failed future to disk | 40 | 3396.8 | 4987.8 | 79874 ? 73163 |

A separate 256 MiB heap diagnostic reserved 10,000 entries with precreated payloads. The thread allocated 142 bytes per reservation. The noisy forced-GC delta of 33 bytes per entry excludes the precreated graph and must not be used for sizing. A 5 ms stage wait took 31.433 ms including future construction and reporting for 10,000 deliberately unfinished admissions. They are synthetic holds, separate from routing. The small pending test completed the late ack and observed zero retained. Admission capacity bounds count, not heap bytes. One file per failed send requires directory and free-space monitoring. The slow path performs synchronous file I/O.

The original R1 journal experiment reported 1, 6, 202, 553 completions past the one-second deadline at 100, 250, 500, 1000 offered. Paired reruns here yielded R1 0, 1, 1, 12 and R2 1, 0, 0, 137. Each revision persisted all 1,850 offered plus 100 warmups. Replay restored 1,950 in 297 ms and 634 ms respectively. These sequential producer samples include pacing in elapsed time and exclude waiting from per-call percentiles. Load, JIT, disk and scheduling vary. The reducer has no intended throughput optimization. No causal capacity inference is warranted. The prior storage and serialization cost increases remain open.
