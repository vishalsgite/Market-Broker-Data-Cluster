# Starting point and scope

Started from published main at **39a88dc0739cd8d878f83fd5653d776f97a139c4**, immediately following [the 02A.2c-R1 handoff](../VYT-E2E-02A.2c-R1/24-INDEPENDENT-REVIEW-HANDOFF.md). Its implementation is 6396af07b2a766e397fc5a03e00f121cb80dfebe. The previous independent pin a1d4debdd28a544e9c615106aac153fea327a677 is the parent of that implementation. Reconciled the clean index, tracked and untracked files, fetched main and origin https://github.com/vishalsgite/Market-Broker-Data-Cluster.git. Main only with no divergence. The fresh preceding publication passed its source, checksum and recorded execution checks. Its production mode remained blocked.

Previous normalized manifest e8715aa4958320c223fcefa3a20cf1d917d2214cbc17ceed494a1c364eba0a05 covers 1,144 files. It accompanies 1,301 Java, 111 Flink and 122 Rust occurrences and 236 requirement decisions. These 236 decisions have no relationship to the number of unconfirmed historical receipts.

## Evidence used

* The imported [02AB-R1 snapshot](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/558f7c3f747b104af1e4b6245b68e65c7c7bb25c) and [02AB-R2](../VYT-E2E-DHAN-02AB-R2/) cover the identified Java tick path. No separate R1 evidence directory was found. [02C](../VYT-E2E-DHAN-02C/) records early native custody and restart work.
* [R5A](../VYT-E2E-DHAN-02C-R5A/) describes ownership and native replay. [R5A-R1](../VYT-E2E-DHAN-02C-R5A-R1/failed-drain.csv) preserves the failed durable trial. [R2](../VYT-E2E-DHAN-02C-R5A-R2/14-RESTART-AND-RECOVERY-RESULTS.csv) preserves the separate crash. Reports 05 and 06 keep both open.
* [R2.1](../VYT-E2E-DHAN-02C-R5A-R2.1/05-ORDERING-ARCHITECTURE.md), [R2.2](../VYT-E2E-DHAN-02C-R5A-R2.2/06-MAPPING-CONVERGENCE-DESIGN.md) and [R2.3](../VYT-E2E-DHAN-02C-R5A-R2.3/05-PUBLICATION-OUTCOME-CONTRACT.md) supply the lane, mapping and recovery contracts. [02A.2c](../VYT-E2E-02A.2c/21-REMAINING-GAPS.md) and [its correction](../VYT-E2E-02A.2c-R1/21-REMAINING-GAPS.md) retain archive limitations.
* The preceding historical reader is safe for the tested completed-candle inputs. Its early fixture in the **older** publication remains invalid. Raw append duplicates, real broker history and external object-store recovery remain independent gates. No upstream coverage inference relies on their success.

No schema or provider activation change. All runtime resources are disposable. See 26 for the commands, 22 for occurrence matching and 23 for the unchanged historical decisions followed by this scope.
