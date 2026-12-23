# Frozen comparison

Use one JVM per commands.csv row with the exact R4.2 arguments. Hold the input generator, 48 scopes, schedule, burst coordinates, fragmented delivery, collection deadline, file force, queue sizes, pending limits, replay batch, observer and bounded drain fixed. Use the R4.2 [contract](../VYT-E2E-DHAN-02C-R4.2/method.md), alternating activity controls and the same post-processing formulas. Each timed case must meet p99 at most 250,000,000 ns, growth at most 64 and all R4.2 correctness gates. Warmup trials are preserved separately. Single comparisons per workload are diagnostic, without a repeatability claim.

Reuse R4.2 run1, open1, syncOpen1, stress and syncLong as the named controls. Do not select the best historical row or repeat runs to exclude a failure. Entries use the same driver except for real PostgreSQL registration, V45 and V54, a periodic five-second check, guarded writer and consumer, and an end-of-series authorization assertion. Include startup, interval and per-obligation misses. The sidecar, transactional Kafka consumer, WAL and SQL observation methods are unchanged. The historical host was on battery. The R5A host was charging before measurements. Do not infer marginal cost from the raw difference. No builds or other timed workloads during measurement.

Source fingerprint 9868906d4abe42607f946a0dc44e04edd0a76b40860f567804d8f744167abd2d.
Driver SHA-256 6e55abe4cf02bfd37ff321b1a5415468d8a6f2b764dc78c96e39ecc38344eab3.
