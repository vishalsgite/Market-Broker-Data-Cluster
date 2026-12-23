# V56 upgrade boundary

The reviewed schema ended at V55. [V56](../../../src/main/resources/db/migration/V56__kite_master_activation.sql) is additive. Existing master timestamps and mapping history remain in place. The quote receipt gets a nullable activation foreign key. The trigger records future status switches. An existing active version is seeded pending, without a backdated availability timestamp. Old unbound quote receipts are ineligible for managed reads.

* The Spring application performs an isolated TimescaleDB installation through Flyway. The normal startup roster uses actual snapshot and reference tables.
* MasterOverlapTest starts with the relevant V55 PostgreSQL schema and preserved reference rows. Two competing ACTIVE rows cause rollback. After the fixture explicitly resolves its synthetic conflict, upgrade succeeds, retains the old activation timestamp and exposes no ready binding until reconciliation. A repeated direct DDL attempt fails, and application restart does not allocate another activation.
* Legacy PostgreSQL fixtures baseline past V1 and V16. The first clean verification failed in those fixtures. MasterSchemaFixture executes the original master portion of V1 and V16 before baselining. No production foreign key or historical assertion was removed. See [attempts](attempts.csv).

Deploy Java and the Rust binary together with acquisition stopped and old writers fenced. Back up the database and custody first. Confirm one legitimate incumbent and reconcile conflicting reference data explicitly. Run migrations through the existing deployment procedure. Verify the activation, complete run, health, alias and native pin before any separately authorized service resumption. Mixed writers and rolling downgrade are unsupported. On failure keep acquisition disabled and restore a consistent prior deployment and database backup through normal operator controls. Do not delete activation rows or mark them ready by hand.

Only disposable fixtures were used. No production migration or restoration was attempted.

The new kite_quote_clock table restricts accepted receipt and economic coordinates by canonical identity during the TTL. It starts empty. A successful quote publication commits the monotonic update alongside the V55 proof. There is no retroactive inference from a current token. See the [rollback counterexample](05-ROOT-CAUSE-ANALYSIS.md).
