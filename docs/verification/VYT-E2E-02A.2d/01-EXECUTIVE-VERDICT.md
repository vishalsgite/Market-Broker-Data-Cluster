# Live acquisition and custody

**Scoped correctness PARTIAL. Production readiness BLOCKED.** In the tested paths the successor no longer exposes a dependent price after a crash and expiry. Late failure reports cannot regress the recorded delivery. Repeated refusal of one capture no longer inflates its frame count. The historical evidence still cannot establish complete acquisition.

| Question | Observed result | Decision |
| --- | --- | --- |
| Can a lost FULL allow LTP 103? | After expiry, four reads returned 103 without prior fields. All four now withhold it. The exact 103 with old OI 500 and volume 100 was never observed. | PASS for the tested successor gate. KI-87 PARTIAL. |
| Can a late failure move the V57 position back? | Frame 2 previously became frame 1. Frame 2 now survives and stale repair affects zero rows. | PASS for the concurrent database cases |
| Does an empty queue establish coverage? | A refused Java frame now latches an unresolved interval. The successor retains the uncertainty. A hard native limit remains an explicit refusal. | PARTIAL |
| What happens at the original overload boundary? | Each new 781-frame run recovered 781 distinct frames. The original 236 confirmations are still missing. Three separate volatile obligations remain unconfirmed. | PASS on bounded replay. Historical recovery BLOCKED. |
| What survives replay? | 10,000 eligible synthetic Kite packets matched the independent field ledger. Both physical copies of the delayed high produced one contribution. | PASS for measured fields and effects |
| Can a correct candle certify uninterrupted acquisition? | No. OHLC 100/105/100/104 with five eligible ticks, volume change 10 and final OI 504 coexisted with an unresolved gap. | Per-candle completeness BLOCKED |

The frozen 1,144 inputs produced 1,313 Java, 111 Flink and 122 Rust passing occurrences. All 1,534 prior identities recur. Twelve Java tests are new. Every module ran again. The offline audit only checks recorded evidence. See [the attempt log](attempts.csv), [the complete inventory](22-TEST-INVENTORY.csv), [the open gates](24-REMAINING-GAPS.md) and [the joint handoff](28-CONSOLIDATED-02A.2c-R1-AND-02A.2d-HANDOFF.md).

No live broker, production store or additional market scope was used. Native qualification remains shadow-only.
