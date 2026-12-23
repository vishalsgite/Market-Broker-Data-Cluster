# Counterexamples on R5A

Run [Review.py](probes/Review.py) from this package. It reconstructs the offer coordinates, expands visibility ranges, matches single-lane committed batches by offset, checks the first 1,024 callback observations and compares every miss and attribution count. [Historical samples](../VYT-E2E-DHAN-02C-R5A/samples.csv) and [misses](../VYT-E2E-DHAN-02C-R5A/misses.csv) are immutable.

| P01/P02 | SQL p99 ms | Maximum ms | Over 250 ms | By entry | During listener | After return | First and last affected due times in seconds |
|---|---:|---:|---:|---:|---:|---:|---|
| open1-1 | 293.893056 | 307.912978 | 320 | 64 | 256 | 0 | 0 to 0.248543689 |
| syncOpen1-1 | 304.819334 | 319.881400 | 288 | 96 | 160 | 32 | 0 to 0.372815533 |
| run1-2 | 155.386334 | 613.722634 | 113 | 104 | 7 | 2 | 48.229166666 to 48.695833333 |

All three affected 48 scopes. Both openings failed all 48 scope p99s. The 240/s run failed none. The listener here is the Kafka consumer. Entry excludes WebSocket, custody, replay, publication and fetch work. The Java return boundary includes successful transaction completion and the observer can see committed rows before that return. These counts describe deadline crossings. They do not isolate causes. R4.2 failed five ordinary and three durable fresh openings.

P03 is confirmed from the retained sustained intervals. R5A had 927,000 observations at 41.448662 / 59.863834 / 70.809747 / 96.871272 / 144.123848 ms, zero misses and -5.3 growth. R4.2 had p99 5,700.012581 ms, 493,662 misses and +4,939 growth. R4.2 began discharging at 21 percent. R5A began on external power at 18 percent. See report 12 for controls.

P04 is confirmed. The 34,401 forced groups correspond to 200.417518 cumulative seconds of selection and 195.3078305 seconds inside file reads, a ratio of 97.45048 percent. The second counter is nested. Adding them would count the same time twice.

P05 is confirmed in RedisQuoteCacheWriter.writeThroughToRedis. An accepted update dispatches a task and each task checks the persistent registration before its Lua command. The batch method loops over this same path. Reports 10 and 11 measure it separately.
