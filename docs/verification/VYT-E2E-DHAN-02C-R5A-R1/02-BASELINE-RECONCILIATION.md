# Reviewed source

The active primary Veryathis checkout had a clean index, worktree and untracked inventory. A fetch from [origin](https://github.com/vishalsgite/Market-Broker-Data-Cluster) found only main. Local main tracked origin/main at 81d5c3bd55ba245c380972619bfd994a37e44584, zero commits in either direction. The historical remote has a disabled push URL. No legacy checkout was used.

| Checkpoint | Git object |
|---|---|
| R4.1 | 74ba9dc86e7b57fd18980b27fe5c06bfc7a15f12 |
| R4.2 implementation | efaeade74713847ecb73098f24ad54ca335f3c3f |
| R4.2 reports | f2cf6b6879d9267f81992bbbfbb39a97c5b00d34 |
| R5A implementation | 95e1c7497a46f00bd6e2a21e0f35d3240726fbdd |
| R5A reports | 81d5c3bd55ba245c380972619bfd994a37e44584 |

R5A offline integrity returned 0. Qualification returned 2 with open1-1 and syncOpen1-1 failing. Independently checked both historical packages against their manifests. Recomputed the 1,120 LF-normalized build inputs at 9868906d4abe42607f946a0dc44e04edd0a76b40860f567804d8f744167abd2d. R5A recorded 1,221 Java, 103 Flink and 120 Rust occurrences. Report 20 compares identities including multiplicity.

The two previously built disposable source materializations matched all input hashes, including the 1,116 inputs of R4.2 at b4a51bd1636fe8179f0a3b7df54223c2c4748ee5f2ea4877d226556fad256bb6. Both controls used the same release executable SHA-256 99998d527d5bfab18dacdfbd3705fc967fc916c2350d9aac6b947aff81c2ac87 and their respective preserved classpaths. The matched runs use the historical drivers without the new diagnostics or post-drain checks. Historical source verification should run on each recorded commit.

## Recovery after the reported loss of power

The campaign was interrupted between processes. The last pre-shutdown status recorded a safe stop at 11% battery. The monitor saw the second mixed-rate JVM switch from AC to battery between seconds 21 and 31 of its sampled lifetime. That JVM finished and drained. All later workloads were withheld. The local implementation commit, frozen manifests, measured files, JFR captures, suites and documentation survived. No test method or individual 900 s offer stream was partly executed at the time of shutdown. The UTC clock gap is outside the trial coordinates. No partial duration contributed to a second process.

On recovery Windows 11, Git 2.46.2, Java 21.0.9, Maven 3.9.12, Rust/Cargo 1.100.0, Docker Desktop engine 29.9.3 and WSL2 were available. No active R1 process or unfinished Git operation was found. Unrelated host processes, old containers and other applications were left alone. Isolated network-disabled disposable containers returned PONG and PostgreSQL 16.15 with TimescaleDB 2.31.0 available. These are separate from the embedded benchmark database. AC was back and battery rose from 8% to 10% before resumption.

The first remote fetch showed the implementation commit one ahead and zero behind origin/main. Git fsck passed. Compared 1,124 normalized source inputs with the frozen list, both Java class trees (985 production and 249 test classes), the release binary, all protocol hashes and 359 saved data files with the pre-stop inventory. Rebuilt the driver in a separate directory and compared all 25 class files byte-for-byte. Recalculated test identities from 206 Maven main and 16 gated Flink execution reports, plus the Rust test output. No separate Failsafe results were counted. No failed class or skipped test was promoted by an old XML file. The two main integration switches run under Surefire.

Recovered 24 complete timing processes including development controls and the completed 900 s matched R5A run. Candidate openings 1 through 5 in both database modes, run1, stress1 and run2 were preserved. The first resumed measurement was stress2. Each resumed process used a fresh JVM. A private append-only recovery record recorded the stage, time, output location, fingerprint and next action. Benchmark output files were closed and flushed and their hashes saved at process boundaries. Host data for the second session must be considered separately. No power setting, antivirus policy or protection was changed.

No pre-shutdown result was found missing or invalid. The later syncLong1 export failure occurred with external power connected. See the separate adverse attempt in report 07 and failed-drain.csv. It remains a mandatory failure. Exactly one new full process was scheduled for its unavailable end-to-end measurements. No failed test or timing distribution was replaced with a passing one.
