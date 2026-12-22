# What failed before the change

The disposable reviewed source ran OrderedReplayTest before implementation. Eleven executions produced ten assertion failures, no errors or skips. The passing measurement found 80 sync admissions, 80 durable files and 1,255,081 microseconds elapsed. See [before and after](counterexamples.txt).

* R3-01. Sealing [1,3] then [2] produced [1,3] at limit two. Sealing [1..7,65] then individual [8..64] gave a prefix ending at 65. Both happened immediately and on reopening. Randomly interleaved nonconsecutive groups also violated the independent sorted oracle.
* R3-02. Two zero bytes passed admission to a group. The real Rust sidecar failed the group, leaving both pending, with no quarantine. Synthetic populated legacy groups with malformed first, middle and last members failed the independent neighbour assertions.
* R3-03. Mixed control first reached zero ordinary forwards. Data first reached one. Neither invoked the disconnect handler. Both now take the evidence path when completely framed.
* R3-04. For i in [0,61800), i mod 48 fixes i mod 4. Twelve instruments per type, zero mixed. See the independent verifier.
* R3-05. The real socket experiment found the same one-force-per-call behavior. Measurements include scheduler delay, a foreground socket and actual committed recovery.

OrderProof halts the writer JVM with status 19 before replay. The next JVM reads actual sealed bytes, starts a compiled sidecar, checks receipts and restarts the spool after one batch. A fresh production consumer loads committed records into disposable SQL. Check each physical position and each as-of value including ties. An initial exploratory oracle assumed each cutoff had a single admission. The retained oracle groups equal availability times on both revisions and independently checks physical order. Counts of cutoff discrepancies include repeated queries at tied instants.
