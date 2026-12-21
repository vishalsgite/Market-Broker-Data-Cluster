# Next engineering decision

NativeSpool performs metadata checks, force and atomic rename per capture. NativeRelay serializes replay. Each IPC acknowledgement waits on the publisher. NativeInbox opens a transaction per result. The serial path misses its budget even without SQL. Measure independently paced admission, IPC, broker and journal boundaries before attributing costs.

Evaluate bounded immutable segments with one writer, a single force per sealed group, explicit completion per member, recovery indexing and retained source compatibility. Track every packet outcome and retry incomplete groups against idempotent storage. Keep bounded independent ordered lanes behind per-scope ordering and assignment fences. Benchmark SQL and offset batching independently. No approach may treat queueing or producer buffering as custody.
