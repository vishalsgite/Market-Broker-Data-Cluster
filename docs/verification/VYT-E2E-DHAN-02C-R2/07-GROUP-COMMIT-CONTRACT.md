# Admission and completion

NativeGroupWriter owns one bounded FIFO per grouped spool. Admission either fails explicitly before a queue offer or waits for the writer's result. A queue offer alone cannot return success. The first waiter opens a bounded collection interval. A group closes on count or time. Scheduling delay can exceed the configured wait. Only those requests enter that seal. A later offer waits for the next seal.

NativeSpool serializes segment construction, capacity checks, forced write, atomic rename and installation in the pending index. A true admission follows the force and rename. An exact pending match reports existing custody. Conflicts fail closed. Any failure during a seal fails its waiters, even if recovery later finds a durable file. A write failure closes admission. A subsequent owner rechecks the files. The lock also protects direct singleton compatibility. A malformed framing boundary is isolated for explicit handling.

No accepted delivery is evicted. A stopped writer refuses queued work and leaves durable work on disk. Timed replay shutdown reports outstanding work. A nonreturning kernel operation is not proven interruptible. Grouping needs concurrent callers. A single synchronous socket can still pay the per-frame barrier plus the collection wait. Do not infer acquisition throughput from the concurrent driver.
