# Opening and recovery

See [boot intervals](startup.csv), [first visible observation and lag](observer.csv) and [stage distributions](12-STAGE-LEVEL-LATENCY.csv). Fresh opening recorded 2,794 ms through Kafka including harness setup and 10,234 ms for embedded PostgreSQL and schema. Wiring and disk took 319 ms, Rust health 618 ms, roster synchronization 15 ms and listener start through assignment 876 ms. Setup includes fixture costs. Acquisition begins after assignment and a common two-second scheduling lead. No market data primes the opening run.

| Boundary | Verdict | Observation |
|---|---|---|
| Local infrastructure provisioning | VERIFIED | Embedded fixtures reached startup conditions |
| Application readiness | PARTIALLY VERIFIED | Real Spring binding, delayed mapping, Rust handshake and listener assignment, independent stages |
| First SQL visibility | FAILED | 284.869 ms from first schedule |
| Cold burst | FAILED | 352 of 10,300 above 250 ms, p99 320.137 ms, maximum 368.551 ms |
| Ordinary warm trials | VERIFIED | All twelve 60-second comparisons reconciled |
| Restart capacity | PARTIALLY VERIFIED | Functional pending replay and process replacement, no sustained reconnect envelope |

Opening receive p99 was 27.127 ms and callback p99 0.343 ms. A significant portion of end-to-end delay occurred downstream. The data cannot isolate class loading, early consumer SQL or metadata individually. Preserve R4 sidecar metadata priming, mapping fencing and assignment checks. No fixed delay or fake business traffic was added to production. No additional initialization change was justified by a controlled component comparison. BacklogProbe, lifecycle and Combined exercise delayed dependencies and restarts. Planned socket reopen between trials does not prove live mid-frame reconnect under load.
