# syncLong1-2 remains FAILED

Source files are unchanged in [R5A-R1](../VYT-E2E-DHAN-02C-R5A-R1/). The function incident in oracle.py expands the firstFrame and count spans in failed-native.csv into a disjoint bitmap starting after the 2,500-observation preparation. It checks every frame in refusal-window.csv, every index, the integer schedule at 1,030/s, the full scope count and the summary. It also checks the aborted assertion and close timing. No 900-second rerun was used.

| Population | Value | Basis |
| --- | ---: | --- |
| Offered after preparation | 927,000 | failed-drain.csv and PROOF line in aborted-observations.txt |
| Coordinates | 2501 through 929500 | local capture sequence, not exchange sequence |
| Native spans and listener entries | 34,087 each | failed-native.csv and failed-listener.csv |
| Represented coordinates | 926,764 | unique expanded spans. Verified, retired and consumer completion counters independently have this total |
| Unconfirmed coordinates | 105491 through 105726 | 236 absent, all 48 scopes represented in the inferred window |
| Accepted but unconfirmed | unknown | no individual durable acceptance proof in the missing interval |
| Physical Kafka delta | unequal | TimedPath.java requires equality before exporting the full reconciliation |
| Individual SQL dispositions for the interval | unavailable | no complete typed export in this failed trial |

The group at 104947 has 32 members. WRITE_CLOSE runs from 99.496794600 s for 0.732597000 s. The first coordinate after the held group and a further 512 is exactly 105491. Scheduled offsets of the absent range run from 99.990291262 to 100.218446601 s. The span at 105427 ends at 105490. The next begins at 105727. The listener's startOffset is a Kafka position, so its continuity cannot fill a capture gap.

The historical refusal count is consistent with saturation before a durable confirmation. The exporter cannot identify the OS cause, establish original bytes, prove all accepted, or prove loss of previously acknowledged records. Status of each original coordinate remains **UNRESOLVED**. The coverage ledger is the original refusal-window.csv keyed by frame. Neither a later bar nor a new run repairs it.

The permanent held-writer controls use the same 32 + 512 + 236 boundary, one following frame and gates at sealing. Both read back every original identity and payload in order. The callback demand test includes asynchronous socket delivery. The admission timeout control forces an explicit refusal with unresolved evidence. These controls measure the corrected implementation only.
