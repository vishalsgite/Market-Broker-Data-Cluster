# Delays, falsification and one failed drain assertion

## R5A 240/s

The historical [samples](../VYT-E2E-DHAN-02C-R5A/samples.csv) hold the verified count at 11,575 while durability rises from 11,581 at 48.272 s through 11,604, 11,634, 11,660 and 11,679. At 48.793 s there are 11,702 durable, 11,581 verified and 121 pending. The selection counter jumps by 518,761,400 ns over one sample interval. The independent detector flags the 113 misses across 48 scopes even with a passing p99. The matched unchanged replayBefore-2 had p99 67.200800 ms, maximum under 88 ms and zero misses. The historical operation cannot be uniquely named.

The 520 ms [interventions](probes/FaultSignature.java) reached separate boundaries of the actual spool. Each arm has 126 valid observations, an isolated broker with a compiled Rust process and database-backed coordination. Artificial delays include an intercepted open, size, read or close, stopping inside digest, and holding the spool or replay monitor. Publication and reply delays are injected at the caller around the IPC call. No internal broker throttle or network replica fault is implied. See [faults](faults.csv) and [samples](fault-samples.csv). Times include interception overhead and scheduling. The control includes the first real send.

| Candidate barrier | Selection ms | Sender ms | Evidence |
|---|---:|---:|---|
| File open / size / read / close | 642.1 / 529.4 / 548.8 / 537.3 | 3.3 to 3.9 | Each can inflate the old read timer |
| After read, before hash | 548.2 | 3.9 | Read counter only 12.9 ms |
| Writer monitor / directory metadata | 546.2 / 549.2 | 5.3 / 5.1 | Prefix waiting rises, blocks writers too |
| Replay monitor | 102.4 | 5.7 | Lock wait starts before the old selection timer |
| Ownership / pool | 14.1 / 6.4 | 529.3 / 519.8 | Send waits, with possible writer impact |
| Before send / after acknowledgement | 7.0 / 11.1 | 532.8 / 539.4 | Publication can precede delayed retirement |
| Observer | 6.0 | 2.7 | Independent visibility delayed despite short replay |

[PauseStudy](probes/PauseStudy.java) used JDI to stop only the newly launched fixture at the reader entry. A replay-thread pause led to 540.878 ms selection with a 16.242 ms maximum heartbeat gap. A JVM-wide pause produced 536.133 ms selection and a 529.285 ms gap. Both retained the two unconfirmed frames and credited no receipt. The R5A periodic observations argue against a continuous whole-JVM stop lasting through all the samples. Without a contemporaneous trace a file operation, monitor or thread delay cannot be distinguished. The result is PARTIALLY VERIFIED.

## R1 failed durable attempt

syncLong1-2 ran the full 900 seconds. [Drain evidence](aborted-observations.txt) records 927,000 offers, 926,764 verified and retired and 926,764 completed by the consumer. The loop can reach this print only with every callback delivered, admitted plus refused equal to all offers, empty spool, SQL visibility and committed offsets equal to acknowledged admissions. All fixture frames have one packet. This implies 236 refused before durable admission. The driver raised the physical-end assertion before it printed the actual end offset or exported the typed audit. The mismatch remains a correctness gate failure. Unknown counts remain unavailable. Do not infer that 236 durably acknowledged records disappeared.

The JFR WRITE_CLOSE interval for the group beginning with frame 104,947 started at 99.496794600 s and lasted 732.597 ms. This interval starts after force and covers channel close before rename. It was on the single seal thread. The group held 32 records. Another 512 fit in the queue. The next frame beyond that capacity was 105,491. The first-frame and group-size series in [failed-native.csv](failed-native.csv) advances from 105,427 with size 64 to 105,727. No other discontinuity occurs. Writer collection timestamps identify the last queued batch at 105,459 and the next at 105,727. The first deferred handoff warning was recorded in this window. Ownership checks stayed successful. The observed queue-wait and ACK discontinuity agree with bounded queue saturation while the writer could not advance. JFR measures elapsed time around close. It cannot determine the contribution of kernel I/O, thread descheduling or filesystem filters.

In a single lane with no other capture generator, frame minus 2,501 maps to the measured schedule. [Refusal window](refusal-window.csv) labels the inferred 236 consecutive slots. The Rust trace identifies group starts and sizes only. [Listener entries](failed-listener.csv) recover 34,087 consumer spans from the JFR file. Under this mapping [657 served observations](failed-late-by-entry.csv) were already over 250 ms at consumer entry. These are inferred lower bounds. There is no exact SQL miss count, p99, typed audit, committed-offset readback value or backlog series for this failed export. There is no merging of its observations with any successful run.

[FailureExport.py](probes/FailureExport.py) adds a failure-only export block after the offer, sampling, drain, physical lookup and end timer. It leaves the assertion in place. The immutable original driver produced the failed trial. All subsequent JVMs including the independent replacement used this export variant. See export-version.csv. There was one extra attempt solely to obtain missing durable timing coverage. The mandatory failure still forces a nonzero qualification exit.

## Other measured incidents

The independent detector uses a 20 ms scheduled gap. Report 17 includes all clusters from exported runs and three historical controls. The 41 fully exported mandatory trials had 42 clusters and 17,138 misses. The incomplete durable attempt has separate direct evidence above. An UNKNOWN operation maximum means no qualifying retained interval, not zero work. Counts in entry, during and after columns are exclusive.

* The AC interruption affected run2. In run2-4 the 1,695 misses occupy three clusters at approximately 54.672 to 57.668 s. Selection reached 352.3 ms around 56.12 s including a 205.9 ms file open. Ownership, transaction and force spans also lengthened. No isolated power or storage cause was proven.
* In stress2-2, 12,161 misses affected 48 scopes from 1.248 to 13.077 s. Of these 11,965 were already late at consumer entry. Sampled scheduled minus observed reached 1,297 and the queue reached 137. A large negative growth result reflects early recovery. It cannot rescue the failed p99. The 1,030/s balanced and three four-lane trials had zero misses.
* stress1-3 and stress3-3 had 160 and 128 misses in six same-burst clusters combined. The first case has an approximately 308 ms gap between observer samples, then pending reaches 224. That alone cannot distinguish delayed scheduling, delivery or observation. stress3-2 had 120 misses.
* The four syncLong2-2 clusters contain 961, 8, 264 and 9 observations around 286.887 to 287.855 s and 380.717 to 381.035 s. The largest overlaps a 186 ms transaction and an 81 ms file operation. A later cluster overlaps a 136 ms file operation. See report 17 and intervals.csv for coordinates and final reconciliation. The next independent process had no misses. This does not resolve the earlier stalls.
