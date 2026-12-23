# Implementation changes

## Native evidence path

* NativeSpool opens the selected durable path with no link following. It checks the format ceiling before allocation, reads a single bounded heap buffer until complete, rechecks the size, compares the stored body length and SHA-256, then passes only the body range to Jackson. Existing cursor proofs, owner indexes, ordering, historical authority, quarantine, force, atomic move and retirement accounting stay in effect. ReplayTimingTest changes the on-disk evidence after an interrupted send, exercises unavailable evidence and checks separated JFR fields. See interruptions.txt for executable recovery controls.
* NativeWire compiles the existing connection validation pattern once. The spool and NativeInbox exercise real configured binding metadata through their own exact Jackson configurations. They check tree and byte round trips before accepting a codec as usable. ObservationJournal resolves the typed delivery, value variants, date, time, depth and field map codecs. No business event or coverage record is created for preparation. The existing database probe remains read-only. Failure to prepare grants no additional permissions.
* RustSidecarClient directly encodes compact typed NDJSON, appends one line delimiter and retains the full 16 MiB bound before the first transport write. The [paired probe](codecs.csv) required byte equality for 2,048 requests. Median encoding was 93.7 us via tree and 33.0 us direct, p99 599.5 and 262.6 us. CompactRequestTest checks framing, type, escaping and limits. Responses still pass through the native semantic oracle.

## Optional diagnostics

PathTiming uses a closed stage enumeration and a JFR duration threshold. Readiness and processing spans are separate. Registration, transaction acquisition, spool, replay, IPC and consumer spans can nest. The collection span records the leading member's queue wait. Native group and singleton diagnostics share a process-wide budget. The budget is consumed even if preparation fails. The fixture alone wraps the JDBC pool and commit methods, enables zero-threshold JFR and records high-detail Rust timings. The default product does none of those three things.

No schema change, SQL pin removal, authority cache, synthetic production traffic, activation permission, queue growth or provider expansion. The Java cache route still checks each asynchronously dispatched write and retains the R5A external fencing restriction. See reports 10 and 11.
