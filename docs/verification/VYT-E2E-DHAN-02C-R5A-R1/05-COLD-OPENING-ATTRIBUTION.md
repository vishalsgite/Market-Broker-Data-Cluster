# Cold opening failed repeatability

Every row starts in a separate process without previous business observations. First visibility and latency are relative to the original offered schedule. JVM age at offer includes provisioning. The last two columns measure distinct properties. Scope failures count p99 over 250 ms out of 48. Gate combines trial p99 and corrected growth. Misses are split by deadline crossing before consumer entry, during the consumer and after its return.

| Process and trial | Age at offer ms | First visible ms | p99 ms | p99.9 ms | Max ms | Misses | Entry / during / after | Scope failures | Gate |
|---|---:|---:|---:|---:|---:|---:|---|---:|---|
| before1-1 | 19368 | 344.283700 | 381.884934 | 383.259156 | 383.259156 | 576 | 448 / 128 / 0 | 48 | FAILED |
| before2-1 | 17936 | 253.315900 | 259.084556 | 287.168578 | 287.168578 | 192 | 0 / 128 / 64 | 48 | FAILED |
| before3-1 | 18148 | 173.854200 | 219.215534 | 259.370600 | 259.370600 | 64 | 0 / 64 / 0 | 0 | PASS |
| open1-1 | 19366 | 217.322100 | 253.495256 | 272.625678 | 272.625678 | 128 | 0 / 128 / 0 | 32 | FAILED |
| syncOpen1-1 | 19243 | 255.140200 | 277.505878 | 277.907834 | 277.907834 | 256 | 0 / 256 / 0 | 48 | FAILED |
| open2-1 | 18402 | 221.109300 | 243.515456 | 265.810278 | 265.810278 | 64 | 0 / 64 / 0 | 0 | PASS |
| syncOpen2-1 | 18478 | 277.772500 | 316.345278 | 324.502034 | 324.502034 | 512 | 192 / 256 / 64 | 48 | FAILED |
| open3-1 | 18333 | 232.664300 | 272.014078 | 274.383756 | 274.383756 | 192 | 0 / 192 / 0 | 48 | FAILED |
| syncOpen3-1 | 19051 | 221.436600 | 235.561456 | 254.788578 | 254.788578 | 64 | 0 / 0 / 64 | 0 | PASS |
| open4-1 | 16942 | 183.362800 | 237.780034 | 272.529200 | 272.529200 | 96 | 0 / 96 / 0 | 0 | PASS |
| syncOpen4-1 | 18617 | 212.695800 | 232.771378 | 237.279156 | 237.279156 | 0 | 0 / 0 / 0 | 0 | PASS |
| open5-1 | 19626 | 241.179500 | 292.800956 | 294.460178 | 294.460178 | 256 | 0 / 256 / 0 | 48 | FAILED |
| syncOpen5-1 | 18426 | 229.232900 | 249.311856 | 255.550678 | 255.550678 | 64 | 0 / 64 / 0 | 0 | PASS |

The three before runs used unchanged R5A with the original measurement code. The extra profileBefore trial used stock JFR. Its 328.469156 ms p99 is also retained. All ten candidate openings were fully traced. The traced development run traceControl and the traceOff counterpart each had one attempt. Their 237.348834 and 243.433500 ms p99 do not isolate overhead. The sample sizes and differing process conditions do not establish that the production edits improved or regressed the opening distribution. Five candidate failures disprove repeatable qualification. The best trial also missed the preferred p99 of 100 ms. The cold restart at report 19 uses an intentionally different interruption fixture.

## First-use timing

Each row summarizes the first nonnegative matching interval per process, sorted by monotonic timestamp across the ten candidate openings. Start is measured from the scheduled first offer. Units are ms. Medians are computed independently. Consumer invocation starts after publication and fetch. The producer acknowledgement and the consumer can overlap. Confirmation of local persistence precedes replay. JDBC commit also occurs on the registration path, so use the transaction and listener intervals to bound business completion.

| Stage | Median start | Latest start | Median duration | Max duration |
|---|---:|---:|---:|---:|
| COLLECTION | 17.983 | 46.524 | 6.648 | 10.038 |
| SERIALIZE | 27.685 | 54.807 | 3.716 | 5.057 |
| SEAL_CHECK | 33.692 | 59.389 | 12.847 | 20.942 |
| FILE_CREATE | 49.035 | 63.55 | 1.669 | 3.497 |
| FILE_WRITE | 50.815 | 64.233 | 0.25 | 0.277 |
| FORCE | 51.094 | 64.367 | 1.083 | 1.866 |
| WRITE_CLOSE | 52.228 | 65.423 | 0.142 | 0.226 |
| RENAME | 52.401 | 65.535 | 0.737 | 1.44 |
| PREFIX | 54.652 | 69.421 | 9.164 | 12.258 |
| READ_OPEN | 62.552 | 75.287 | 12.758 | 15.24 |
| READ_CONTENT | 71.185 | 88.655 | 0.133 | 0.187 |
| DIGEST | 71.374 | 88.918 | 0.638 | 0.939 |
| DECODE | 71.742 | 89.058 | 7.502 | 11.226 |
| SELECT | 62.515 | 75.239 | 37.372 | 42.293 |
| REPLAY_CHECK | 95.179 | 116.602 | 2.302 | 3.603 |
| IPC_SEND | 97.531 | 120.293 | 2.731 | 4.867 |
| IPC_WAIT | 98.981 | 122.847 | 39.992 | 53.865 |
| IPC_TOTAL | 97.443 | 120.221 | 43.455 | 57.484 |
| VALIDATE | 139.764 | 165.184 | 10.669 | 34.374 |
| CONSUME | 127.314 | 150.848 | 92.879 | 121.824 |
| PACKETS | 127.328 | 150.856 | 17.742 | 27.18 |
| TX_OPEN | 144.319 | 177.981 | 0.67 | 1.174 |
| INBOX_PIN | 144.866 | 178.61 | 1.066 | 14.133 |
| RAW_INSERT | 149.952 | 180.124 | 10.447 | 21.087 |
| PROJECT | 160.235 | 201.235 | 14.348 | 20.248 |
| TYPED_ENCODE | 173.315 | 221.561 | 29.483 | 32.137 |
| SCOPE_LOCK | 198.743 | 252.712 | 3.068 | 3.345 |
| HEADS | 201.595 | 256.272 | 2.872 | 5.871 |
| TYPED_INSERT | 205.458 | 259.126 | 10.404 | 12.115 |
| TYPED | 173.273 | 221.502 | 47.112 | 49.747 |
| TX_TOTAL | 144.317 | 177.978 | 76.152 | 94.214 |

The slow first consumer includes packet validation, projection, a generation pin, typed encoding and inserts. Typed encoding alone took a median 29.48 ms in the first poll. Before that, the first replay selection took 37.37 ms and the initial IPC round trip 43.45 ms at the median. The first serialization, open, validation and SQL costs share the initial burst. These are nested durations. Class loading, scheduler delays, filesystem internals and database planning were not independently isolated. The SQL observer counts time through its actual query return. No overhead is subtracted. See [first events](first-path.csv), [startup timeline](startup.csv), [prefix distributions](06-FIRST-USE-TRANSACTION-RESULTS.csv), [first 1,024 deliveries](early.csv), [native duration groups](native.csv), [consumer batches](transactions.csv) and [sampled JVM stacks](sampled-jvm.csv).

No warmup packet was inserted into a cold process. Registration, preparation and assignment readiness remain independent of fresh market input, economic eligibility and delivery safety. The timing signal supports pre-market preparation and transparent reporting of first-use costs. It does not establish a guaranteed opening time.
