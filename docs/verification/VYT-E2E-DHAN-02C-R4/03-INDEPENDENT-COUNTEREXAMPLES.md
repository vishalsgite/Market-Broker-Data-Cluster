# Reproduction against R3

A disposable Git archive of 030b6ca contained every recorded build input. The only baseline Java addition for the two file counterexamples was the first three occurrences in RecoveryReviewTest. The red suite recorded three executed, one failure and one error. See [observations](counterexamples.txt).

* R4-01 used the real checksum envelope, fixed generation, capture 1 with two zero bytes, a permanent MalformedFrame, a reopen, the exact repeat and capture 2 with Kite hex 000100080000010100002ee1. The sender deliberately returned an offline error on valid input so that each of six attempts could independently see the neighbour. R3 admitted the repeat. All attempts reported Existing quarantine and two pending. R4 rejected the repeat. The sender saw 2 on all six attempts. The separate compiled probe checks actual settlement.
* R4-02 originally selected 1 of 1 under an 8-byte current limit. Opening the two-member equivalent raised Restore original frame limit. The new run selected 1 of 1 and 2 of 2. Both retained the attempted originals during a simulated outage. The fixture keeps original identities, interpretation, 4,096-byte file policy and topic.
* R4-03 used Boundaries against each build. Two valid frames were submitted while holding the disk monitor. Both futures were incomplete, durable count was zero and restart returned zero. R4 detects a possible gap. The bytes remain unavailable. No delivery acknowledgement had been issued.

## Reachability

NativeSpool.admit and defer route malformed frames to singleton storage. NativeGroupWriter accepts framed neighbours and calls seal, which rechecks identities. RustFrameForwardingBridge supplies captured Kite coordinates or forwards Dhan to NativeRelay. Ordinary new socket deliveries allocate new positions. The collision requires reuse of original coordinates, for example restored ready files beside diagnostics or an explicit resend through an identity-preserving caller. An unknown acknowledgement normally leaves the original pending. SQL as-of reconstruction does not resubmit captures. No spontaneous repeat of a socket-assigned sequence or live provider outage was established.

Every local replay starts from the configured directory, so policy changes at restart can affect real pending work. A deferred callback may release demand while an earlier submission is still in process memory. A process stop at that point is independently reachable with no broker fault.

The first external debugger run reached the post-append boundary but a Windows file lock had not yet been released on immediate reopen. The final probe waits up to five seconds for the original lock and never overrides ownership. An initial combined outage also terminated the probe at an explicit close timeout. The final probe records that outcome, stops the unavailable sender and awaits actual release before any new owner proceeds.
