# 13 · Application and recovery verification

From a clean MBDC checkout, use Java 21, offline Maven dependencies, isolated Docker images and a synthetic-only environment. Use the packaged BSS fixture built from the pinned revision. Supply absolute external scratch paths. The disposable databases must have no route to owner services. The scripts compile test observers outside Git.

```powershell
$bss = (Resolve-Path ../broker-session-service/target/broker-session-service-1.0.0.jar).Path
$a = (Resolve-Path ../audit-output/VYT-E2E-10A-R1).Path
$r = "docs/verification/VYT-E2E-10A-R1"
mvn -o -B "-DargLine=-Xmx1800m -Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" "-Dphase9.bss=$bss" clean verify
python -B docs/verification/VYT-E2E-10A/rehearsal/run.py outage $bss "$a/day"
python -B "$r/capture.py" "$a/day" $bss "$a/handoff"
$cp = "@$a/day/args"
javac -proc:none -encoding UTF-8 -d "$a/day" $cp "$r/ProducerFixture.java" "$r/AuthorityRace.java" "$r/DeathProbe.java"
java "-Duser.timezone=UTC" "-Djava.net.preferIPv4Stack=true" $cp com.marketdata.witness.ProducerFixture "$a/producer"
java "-Duser.timezone=UTC" "-Djava.net.preferIPv4Stack=true" $cp Audit com.marketdata.historical.archive.AuthorityRace
java "-Duser.timezone=UTC" "-Djava.net.preferIPv4Stack=true" $cp com.marketdata.historical.archive.DeathProbe
```

Use a new scratch directory and verify exit status after each command. The rehearsal extracts the application's BOOT-INF/classes and uses the exact Surefire dependency path. The observer installs the real resolver in Spring and captures fixture events and decision JSON. Keep outputs local. Reproduction at the parent uses Baseline.java with the original build classpath. Compile that probe separately. It is specific to the parent.

The independent AuthorityRace and DeathProbe runs used compiled Maven classes. A reviewer can also execute them against the extracted classes as shown. The race left one successor. The recovery run witnessed exit 91, two exits 92, exit 93, two exits 94, one approved 105/1045/77 revision, two physical deliveries and no pending publication. The pre-force frame at exit 85 had no financial row. The successor retained the gap. Details and limits are in [08](08-CUSTODY.md).


## Packaged outage day

A new execution of the earlier outage driver completed after the final application build. MBDC used extracted executable-jar classes, Spring and real brokers' loopback substitutes. The test launched the packaged session fixtures with synthetic state. It installed 30,007 synthetic instrument records with zero invalid or failed and dispatched six FULL subscriptions.

* The prepared multiset had 766 provider, product and value keys and 780 expected occurrences including deliberate repeats. Committed deserialization returned that exact multiset and 780 distinct delivery IDs. The split was 393 Kite and 387 Dhan. No missing key, unexpected multiplicity or duplicate delivery remained. Phase controls included 375 numbered offers per feed plus opening, specialist and transition inputs.
* The SQL wait was witnessed at offer 150. With the broker stopped during dispatch and Redis client offline the pending Dhan count was 225. It drained to zero. There were two BSS restarts and two rotations. The fixture checked reference version replay and initial KITE primary with DHAN OI.
* The independent SQL comparison checked committed live, nonsynthetic OHLC and OI and the complete map of contribution counts. The futures incremental total was 16,875. This accelerated run placed 378 contributions for the future and three each for the other five instruments in six real clock buckets. The civil-time 375/390 coordinate proof is the separate SQL calendar test. There is no inference of a complete exchange tape or throughput capacity.

## Packaged handoff

Eight of eight observer tests passed, with zero skipped or failed. The three extra consumer scans of earlier Dhan deliveries overlap. Across scans there were 61 observed records, 19 distinct delivery identities with 19 distinct documents including six specialist sides. The independent option-chain scan added three distinct records. There was one authenticated contract schedule and one hybrid decision. The SQL notice witnesses comprised four linked status documents, a replacement and withdrawal, a fenced interval and a single quarantine replacement observed twice. Those counts describe observation of the fixture, not additional production outbox effects. See [capture.py](capture.py). Preserve unique identity and compare content on repeat reads. The exported Dhan documents are JSON representations after committed deserialization. They are unsuitable for a byte-for-byte transport claim.

[ProducerFixture](ProducerFixture.java) also completed 5/5 through the packaged MBDC production classes and isolated Kafka, saving original keys, values, offsets and timestamps for the synthetic Kite handoff. These are local source witnesses. No consumer was granted authority by collecting them.
