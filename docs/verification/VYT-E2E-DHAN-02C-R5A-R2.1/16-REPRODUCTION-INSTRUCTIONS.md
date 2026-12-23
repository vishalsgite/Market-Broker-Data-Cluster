# Reproduction

Use a clean detached checkout of this evidence revision with Git ancestry, Java 21, Python 3, Maven and the R2 Docker Desktop fixtures. Use no broker configuration or production secrets. The commands below run from the MBDC root. Use only disposable database services. As in R2, use the locally available dependency cache, matching Rust binaries and no external provider profiles.

~~~powershell
$d='docs/verification/VYT-E2E-DHAN-02C-R5A-R2.1'
python -B "$d/verify.py"
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dtest=QuoteOrderingTest,QuoteAuthorityTest,RedisQuoteCacheWriterTest" test
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" clean verify
~~~

For the original failure copy only baseline/QuoteOrderingTest.java to src/test/java/com/marketdata/connectivity/ownership in a separate clean 452448f0df8160aaec00e93a56dab46eca7aba83 checkout. Run the focused command with -Dtest=QuoteOrderingTest. Expect one assertion failure after all twelve ORDER lines. The permanent final file adds controls. The token starts at 258 and increases by 256 for each attempted order within the experiment. The source and master stay fixed. Each independent trial uses a fresh key.

Read inputs.sha256 as SHA-256, two spaces and the relative path with LF normalization. Checksums cover all package files except their own manifest. The changed file list covers paths outside the evidence directory. Reproduce the full R2 audit separately on the prior revision. The offline verifier diagnoses evidence integrity and deterministic arithmetic. It does not execute the recorded services or grant production eligibility.
