package com.marketdata.instrument.service;

import com.marketdata.instrument.canonical.*;
import com.marketdata.instrument.contractspec.*;
import com.marketdata.instrument.kite.*;
import com.marketdata.instrument.model.*;
import com.marketdata.instrument.repository.*;
import com.marketdata.instrument.resolver.InMemoryInstrumentResolver;
import com.marketdata.instrument.snapshot.*;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.lang.reflect.*;
import java.math.BigDecimal;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import static org.junit.jupiter.api.Assertions.*;

public class MasterOverlapTest {
    @EnableTransactionManagement
    static class Transactions {}
    static String migration(String name) throws Exception {
        return Files.readString(Path.of("src/main/resources/db/migration/"+name+".sql"));
    }
    public static void migrate(JdbcTemplate db) throws Exception {
        previous(db);
        db.execute(migration("V56__kite_master_activation"));
        db.execute(migration("V57__kite_quote_recovery"));
    }
    static void previous(JdbcTemplate db) throws Exception {
        String base=migration("V1__initial_schema");
        db.execute(base.substring(base.indexOf("CREATE TABLE IF NOT EXISTS instrument_master_versions")));
        for (var name:List.of("V3__instrument_master","V11__canonical_instrument_mapping","V16__provider_instrument_master_snapshots"))
            db.execute(migration(name));
        String specs=migration("V41__reference_data_foundation");
        db.execute(specs.substring(specs.indexOf("CREATE TABLE instrument_contract_spec_versions"),
                specs.indexOf("CREATE TABLE corporate_actions")));
        db.execute(migration("V47__allow_nontradable_index_sizes"));
        db.execute(migration("V63__observed_specification_precision"));
        for (String ddl : List.of("V45__live_gateway_ownership","V54__gateway_generation",
                "V55__quote_authority")) db.execute(migration(ddl));
    }

    public static InstrumentMasterSyncedEvent roster(int i) {
        var id=new UUID(33,100-i);
        var day=LocalDate.of(2027,1,5).plusWeeks(i-1);
        var side=i%2==1?OptionType.CE:OptionType.PE;
        var strike=BigDecimal.valueOf(24500L+i*500);
        var symbol="NIFTY"+day.toString().replace("-","")+strike+side;
        var tick=new BigDecimal(i==1?"0.05":"0.10");
        var option=new DerivativeContract(50001,id,"NIFTY",day,strike,side,75-5*i,tick,"OPTIONS",symbol,"NFO");
        return new InstrumentMasterSyncedEvent(id,List.of(
                new Instrument(50001,id,301,symbol,"NIFTY",BigDecimal.ZERO,tick,75-5*i,
                        InstrumentType.valueOf(side.name()),"NFO-OPT","NFO",true),
                new Instrument(50002,id,302,"STABLE","STABLE",BigDecimal.ZERO,tick,i,InstrumentType.EQ,"NSE","NSE",true),
                new Instrument(50100+i,id,400+i,"EX"+i,"SYN",BigDecimal.ZERO,tick,1,InstrumentType.EQ,"NSE","NSE",true)),
                List.of(option));
    }
    public static UUID expected(int i) {
        var o=roster(i).derivatives().getFirst();
        String key="NFO|NFO-OPT|OPTION|NIFTY|"+o.expiryDate()+"|"+o.strikePrice()+"|"+o.optionType()+"|"+o.tradingSymbol();
        return UUID.nameUUIDFromBytes(key.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    public static class Run implements AutoCloseable {
        final AnnotationConfigApplicationContext ctx=new AnnotationConfigApplicationContext();
        final InMemoryInstrumentResolver resolver=new InMemoryInstrumentResolver();
        final InstrumentRepository repo;
        public final JdbcTemplate db;
        public final CanonicalInstrumentMappingService delegate;
        public final KiteMappingAuthority authority;
        final AtomicInteger counter=new AtomicInteger();
        volatile int pause, fault, halt;
        volatile CountDownLatch entered, proceed;
        final KiteInstrumentMappingSyncService listener;
        final com.zaxxer.hikari.HikariDataSource pool=new com.zaxxer.hikari.HikariDataSource();
        public Run(javax.sql.DataSource dataSource) {
            pool.setDataSource(dataSource);
            db=new JdbcTemplate(pool);
            ctx.register(Transactions.class);
            ctx.registerBean(JdbcTemplate.class,()->db);
            ctx.registerBean(DataSourceTransactionManager.class,()->new DataSourceTransactionManager(pool));
            ctx.registerBean(NamedParameterJdbcTemplate.class,()->new NamedParameterJdbcTemplate(pool));
            ctx.register(JdbcInstrumentRepository.class,JdbcCanonicalInstrumentRepository.class,
                    JdbcProviderInstrumentMappingRepository.class,CanonicalInstrumentMappingServiceImpl.class,
                    JdbcInstrumentMasterSnapshotRepository.class,JdbcInstrumentContractSpecHistoryRepository.class);
            ctx.refresh();
            repo=ctx.getBean(InstrumentRepository.class);
            authority=new KiteMappingAuthority(db,ctx.getBean(DataSourceTransactionManager.class),repo);
            delegate=ctx.getBean(CanonicalInstrumentMappingService.class);
            var controlled=(CanonicalInstrumentMappingService)Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[]{CanonicalInstrumentMappingService.class},(p,m,a)->{
                        int n=m.getName().equals("registerMapping")?counter.incrementAndGet():-1;
                        if (n==fault) throw new IllegalStateException("injected registration failure");
                        Object result;
                        try { result=m.invoke(delegate,a); }
                        catch(InvocationTargetException ex) {throw ex.getCause();}
                        if (n==halt) Runtime.getRuntime().halt(72);
                        if (n==pause) {
                            entered.countDown();
                            if (!proceed.await(25,TimeUnit.SECONDS)) throw new IllegalStateException("gate expired");
                        }
                        return result;
                    });
            listener=new KiteInstrumentMappingSyncService(controlled,new InstrumentMasterSnapshotRecorderImpl(
                    ctx.getBean(InstrumentMasterSnapshotRepository.class)),new InstrumentContractSpecHistoryRecorderImpl(
                    ctx.getBean(InstrumentContractSpecHistoryRepository.class)));
            org.springframework.test.util.ReflectionTestUtils.setField(listener,"authority",authority);
        }
        public void activate(int id) {
            var e=roster(id);
            if (repo.loadInstrumentsByVersion(e.versionId()).isEmpty()) {
                repo.createMasterVersion(MasterVersionRecord.createInitial(e.versionId(),"fixture://synthetic"));
                repo.persistAndActivate(e.versionId(),e.instruments(),e.derivatives());
            } else repo.activateMasterVersion(e.versionId());
            resolver.reloadCache(e.instruments(),e.derivatives());
        }
        void start(int id) {
            counter.set(0);
            listener.onInstrumentMasterSynced(roster(id));
        }
        void join() throws Exception {
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(40)).until(()->!listener.busy());
        }
        public void run(int id) throws Exception { start(id); join(); }
        public void restart() throws Exception {
            counter.set(0);
            var service=new InstrumentMasterServiceImpl(null,null,ignored->{},repo,resolver,
                    event->listener.onInstrumentMasterSynced((InstrumentMasterSyncedEvent)event));
            service.initializeCacheOnStartup();
            service.publishStartupMaster();
            join();
        }
        int count() {return db.queryForObject("select count(*) from provider_instrument_mappings where effective_to is null",Integer.class);}
        void inspect(String name,int i,List<String> failed) {
            assertEquals(roster(i).versionId(),resolver.getActiveMasterVersion());
            assertEquals(roster(i).versionId(),repo.getActiveMasterVersion().orElseThrow().versionId());
            var snap=delegate.buildFullSnapshot();
            var target=snap.entries().stream().filter(e->e.providerInstrumentId().equals("50001"))
                    .map(MappingSnapshotEntry::canonicalInstrumentId).findFirst().orElse("absent");
            var expectedSet=Set.of("50001","50002",""+(50100+i));
            var actual=snap.entries().stream().map(MappingSnapshotEntry::providerInstrumentId).collect(java.util.stream.Collectors.toSet());
            int missing=(int)expectedSet.stream().filter(x->!actual.contains(x)).count();
            int extra=(int)actual.stream().filter(x->!expectedSet.contains(x)).count();
            int lot=db.queryForObject("select coalesce(max(c.lot_size),0) from provider_instrument_mappings m join canonical_instruments c using(canonical_instrument_id) where m.provider_instrument_id='50002' and m.effective_to is null",Integer.class);
            int archived=db.queryForObject("select count(*) from instrument_master_snapshot_runs where total_persisted=3",Integer.class);
            boolean ok=target.equals(expected(i).toString()) && lot==i && missing==0 && extra==0;
            System.out.printf("R22 MAP %s,%d,%s,%s,%d,%d,%d,%d,%s%n",name,i,expected(i),target,lot,missing,extra,archived,ok);
            if (!ok) failed.add(name);
            assertTrue(authority.ready(roster(i).versionId()));
            assertEquals(expected(i),authority.live(50001,false).orElseThrow().canonical());
        }
        void overlap(int count,List<String> failed) throws Exception {
            activate(1);
            entered=new CountDownLatch(1);
            proceed=new CountDownLatch(1);
            pause=1;
            try {
                start(1);
                assertTrue(entered.await(15,TimeUnit.SECONDS));
                for (int n=2;n<=count;n++) {
                    activate(n);
                    listener.onInstrumentMasterSynced(roster(n));
                    assertTrue(authority.live(50001,false).isEmpty());
                }
            } finally {pause=0;proceed.countDown();}
            join();
            inspect(count==2?"A":"C",count,failed);
        }
        public void close(){ctx.close();pool.close();}
    }
    public static void main(String[] args) throws Exception {
        var pg=new org.postgresql.ds.PGSimpleDataSource();
        pg.setServerNames(new String[]{"127.0.0.1"});
        pg.setPortNumbers(new int[]{Integer.parseInt(args[0])});
        pg.setDatabaseName("postgres");
        pg.setUser("postgres");
        try (var r=new Run(pg)) {
            r.halt=2;
            r.restart();
        }
    }
    @Test void activationOrderRollbackFailureAndRestart() throws Exception {
        var failures=new ArrayList<String>();
        try (var pg=EmbeddedPostgres.builder().start()){
            migrate(new JdbcTemplate(pg.getPostgresDatabase()));
            try(var r=new Run(pg.getPostgresDatabase())){
                r.overlap(2,failures);
                r.activate(1);r.activate(2);r.run(2);r.run(1);r.inspect("B",2,failures);
                r.overlap(4,failures);
                r.activate(1);r.run(1);
                var a=r.authority.current().orElseThrow();
                var captured=r.db.queryForObject("SELECT clock_timestamp()",java.sql.Timestamp.class).toInstant();
                r.activate(2);r.run(2);
                var b=r.authority.current().orElseThrow();
                var knowledge=r.db.queryForObject("SELECT clock_timestamp()",java.sql.Timestamp.class).toInstant();
                assertEquals(expected(1),r.authority.historical(50001,a.master(),captured,knowledge).orElseThrow().canonical());
                assertEquals(expected(2),r.authority.historical(50001,b.master(),knowledge,knowledge).orElseThrow().canonical());
                assertEquals(InstrumentType.CE,r.authority.atReceipt(50001,captured).orElseThrow().instrumentType());
                assertEquals(InstrumentType.PE,r.authority.atReceipt(50001,knowledge).orElseThrow().instrumentType());
                assertTrue(r.authority.atReceipt(50001,Instant.EPOCH).isEmpty());
                assertTrue(r.authority.interval(50001,captured,knowledge).isEmpty());
                var applied=r.db.queryForObject("SELECT applied_at FROM kite_master_activation WHERE activation=?",
                        java.sql.Timestamp.class,b.id()).toInstant();
                assertTrue(r.authority.historical(50001,b.master(),applied.minusNanos(1),applied.minusNanos(1)).isEmpty());
                assertTrue(r.authority.historical(50001,b.master(),applied,applied).isPresent());
                assertEquals(3,r.db.queryForObject("SELECT count(*) FROM exchange_instruments WHERE version_id=?",
                        Integer.class,roster(3).versionId()));
                assertEquals(1,r.db.queryForObject("SELECT count(*) FROM derivative_contracts WHERE version_id=?",
                        Integer.class,roster(3).versionId()));
                assertTrue(r.authority.historical(50001,b.master(),captured,knowledge).isEmpty());
                r.activate(1);r.run(1);
                assertTrue(r.authority.current().orElseThrow().id()>b.id());
                r.inspect("D",1,failures);
                var active=r.authority.current().orElseThrow();
                var first=r.db.queryForObject("SELECT min(activation) FROM kite_master_activation",Long.class);
                assertTrue(first<active.id());
                var now=r.db.queryForObject("SELECT clock_timestamp()",java.sql.Timestamp.class).toInstant();
                assertEquals(expected(1),r.authority.historical(50001,active.master(),now,now).orElseThrow().canonical());
                assertTrue(r.authority.historical(50001,UUID.randomUUID(),now,now).isEmpty());
                assertTrue(r.authority.historical(50001,active.master(),now,now.minusSeconds(1)).isEmpty());
                r.run(2);r.inspect("E",1,failures);
                for(int j=1;j<=3;j++){
                    r.activate(4+j);r.fault=j;r.run(4+j);r.fault=0;
                    assertTrue(r.authority.live(50001,false).isEmpty());
                    assertEquals(1,r.authority.current().orElseThrow().failures());
                    r.counter.set(0);
                    r.listener.reconcilePending();r.join();
                    r.inspect("G"+j,4+j,failures);
                }
                r.activate(8);
            }
            try(var r=new Run(pg.getPostgresDatabase())){
                r.restart();r.inspect("H",8,failures);r.activate(9);
            }
            var child=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                    "-cp",System.getProperty("surefire.test.class.path",System.getProperty("java.class.path")),
                    MasterOverlapTest.class.getName(),String.valueOf(pg.getPort())).inheritIO().start();
            assertTrue(child.waitFor(60,TimeUnit.SECONDS));
            assertEquals(72,child.exitValue());
            try(var r=new Run(pg.getPostgresDatabase())){
                assertTrue(r.authority.live(50001,false).isEmpty());
                assertEquals(3,r.count());
                System.out.println("R22 CHILD activeBeforeRestart="+r.count());
                r.restart();r.inspect("F",9,failures);
            }
        }
        assertEquals(List.of(),failures);
    }
    @Test void populatedUpgradeAndConflictingIncumbents() throws Exception {
        try (var pg=EmbeddedPostgres.builder().start()) {
            var db=new JdbcTemplate(pg.getPostgresDatabase());
            previous(db);
            try(var r=new Run(pg.getPostgresDatabase())) {
                r.activate(1);
                var a=roster(1).versionId();
                var when=db.queryForObject("SELECT activated_at FROM instrument_master_versions WHERE version_id=?",
                        java.sql.Timestamp.class,a);
                var b=roster(2).versionId();
                r.repo.createMasterVersion(MasterVersionRecord.createInitial(b,"fixture://conflict"));
                db.update("UPDATE instrument_master_versions SET status='ACTIVE' WHERE version_id=?",b);
                var upgrade=migration("V56__kite_master_activation");
                assertThrows(org.springframework.dao.DataAccessException.class,()->db.execute(upgrade));
                assertEquals(2,db.queryForObject("SELECT count(*) FROM instrument_master_versions WHERE status='ACTIVE'",Integer.class));
                assertNull(db.queryForObject("SELECT to_regclass('kite_master_activation')",String.class));
                db.update("UPDATE instrument_master_versions SET status='FAILED' WHERE version_id=?",b);
                db.execute(upgrade);
                assertEquals(when,db.queryForObject("SELECT activated_at FROM instrument_master_versions WHERE version_id=?",
                        java.sql.Timestamp.class,a));
                assertFalse(r.authority.ready(a));
                assertTrue(r.authority.live(50001,false).isEmpty());
                r.restart();
                assertTrue(r.authority.ready(a));
                assertTrue(r.authority.historical(50001,a,when.toInstant().minusSeconds(1),Instant.now()).isEmpty());
                assertThrows(org.springframework.dao.DataAccessException.class,()->db.execute(upgrade));
            }
            try(var r=new Run(pg.getPostgresDatabase())) {
                r.restart();
                assertEquals(expected(1),r.authority.live(50001,false).orElseThrow().canonical());
                assertEquals(1,r.db.queryForObject("SELECT count(*) FROM kite_master_activation",Integer.class));
                var v57=migration("V57__kite_quote_recovery");
                r.db.execute(v57);
                assertEquals(0,r.db.queryForObject("SELECT count(*) FROM kite_quote_recovery",Integer.class));
                assertEquals(expected(1),r.authority.live(50001,false).orElseThrow().canonical());
                assertThrows(org.springframework.dao.DataAccessException.class,()->r.db.execute(v57));
                System.out.println("R23 UPGRADE V56,V57,UNCHANGED_BINDING,NO_INFERRED_REPAIR");
                System.out.println("R22 UPGRADE V55,V56,CONFLICT_ROLLED_BACK,QUALIFIED_ON_RESTART,1");
            }
        }
    }

    @Test void equivalentProviderContractAndConflictingSpecifications() throws Exception {
        try(var pg=EmbeddedPostgres.builder().start()){
            migrate(new JdbcTemplate(pg.getPostgresDatabase()));
            try(var r=new Run(pg.getPostgresDatabase())){
                r.activate(1);r.run(1);
                var o=roster(1).derivatives().getFirst();
                long token=(2L<<32)|50001;
                for (int i=0;i<3;i++) {
                    var attr=new CanonicalInstrumentAttributes(InstrumentClass.OPTION,"NIFTY",o.expiryDate(),
                            new BigDecimal("25000.000000"),OptionType.CE,"NFO","NFO-OPT",
                            i==1?65:70,new BigDecimal(i==2?"0.10":"0.05"),o.tradingSymbol(),null,o.expiryDate());
                    var request=new MappingRegistrationRequest(ProviderName.DHAN,Long.toString(token),attr,
                            MappingSource.INSTRUMENT_MASTER_SYNC);
                    if (i==0) {
                        var result=r.delegate.registerMapping(request);
                        assertEquals(expected(1),result.canonicalInstrument().canonicalInstrumentId());
                        assertEquals(ProviderName.DHAN,result.mapping().provider());
                    } else assertThrows(IllegalStateException.class,()->r.delegate.registerMapping(request));
                }
                assertEquals(70,r.db.queryForObject("SELECT lot_size FROM canonical_instruments WHERE canonical_instrument_id=?",
                        Integer.class,expected(1)));
                assertEquals(0,new BigDecimal("0.05").compareTo(r.db.queryForObject(
                        "SELECT tick_size FROM canonical_instruments WHERE canonical_instrument_id=?",BigDecimal.class,expected(1))));
                assertEquals(1,r.db.queryForObject("SELECT count(*) FROM provider_instrument_mappings WHERE provider='DHAN'",Integer.class));
                var at=r.db.queryForObject("SELECT clock_timestamp()",java.sql.Timestamp.class).toInstant();
                assertEquals(expected(1),r.delegate.resolveCanonicalId(ProviderName.KITE,"50001",at).orElseThrow());
                r.activate(2);
                var pending=r.db.queryForObject("SELECT clock_timestamp()",java.sql.Timestamp.class).toInstant();
                assertTrue(r.delegate.resolveCanonicalId(ProviderName.KITE,"50001",pending).isEmpty());
                r.run(2);
                assertEquals(expected(1),r.delegate.resolveCanonicalId(ProviderName.KITE,"50001",at).orElseThrow());
                assertFalse(r.delegate.resolveMappingCoverage(ProviderName.KITE,"50001",at,Instant.now()).isFullyResolved());
                assertEquals(expected(2),r.authority.live(50001,false).orElseThrow().canonical());
                System.out.println("R22 SPEC EQUIVALENT,LOT_CONFLICT,TICK_CONFLICT,PREDECESSOR_PRESERVED");
            }
        }
    }
    @Test void anotherProcessAndRetryCeilingAreObservable() throws Exception {
        try(var pg=EmbeddedPostgres.builder().start()) {
            migrate(new JdbcTemplate(pg.getPostgresDatabase()));
            try(var a=new Run(pg.getPostgresDatabase());var b=new Run(pg.getPostgresDatabase())) {
                a.activate(1);a.run(1);
                var replica=new InstrumentMasterServiceImpl(null,null,ignored->{},b.repo,b.resolver,
                        event->b.listener.onInstrumentMasterSynced((InstrumentMasterSyncedEvent)event));
                replica.reconcileLocalRoster();b.join();
                assertEquals(roster(1).versionId(),b.resolver.getActiveMasterVersion());
                a.activate(2);
                for(int i=1;i<=3;i++) {
                    a.counter.set(0);a.fault=2;
                    a.listener.reconcilePending();a.join();
                    assertEquals(i,b.authority.current().orElseThrow().failures());
                }
                a.listener.reconcilePending();a.join();
                assertEquals(3,b.authority.current().orElseThrow().failures());
                assertEquals("DOWN",b.authority.health().getStatus().getCode());
                assertTrue(b.authority.live(50001,false).isEmpty());
                replica.reconcileLocalRoster();b.join();
                assertEquals(roster(2).versionId(),b.resolver.getActiveMasterVersion());
                assertEquals(expected(2),a.authority.live(50001,false).orElseThrow().canonical());
                assertEquals("UP",b.authority.health().getStatus().getCode());
            }
        }
    }

    @Test void independentNormalizedContractKeys() {
        var random=new Random(522);
        var ids=new HashSet<UUID>();
        for(int i=0;i<160;i++){
            String venue=i%2==0?"NFO":"BFO";
            String segment=venue+"-OPT";
            String side=(i/2)%2==0?"CE":"PE";
            LocalDate expiry=LocalDate.of(2026,12,1).plusWeeks(i/4);
            int strike=25000+random.nextInt(3)*50;
            String key=venue+"|"+segment+"|OPTION|NIFTY|"+expiry+"|"+strike+"|"+side+"|SYN";
            UUID expected=UUID.nameUUIDFromBytes(key.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            var data=new CanonicalInstrumentAttributes(InstrumentClass.OPTION," nifty ",expiry,
                    BigDecimal.valueOf(strike).setScale(random.nextInt(7)),OptionType.valueOf(side),venue,segment,
                    70,new BigDecimal("0.05")," Syn ",null,expiry);
            assertEquals(expected,CanonicalInstrumentIdGenerator.generate(data));
            assertTrue(ids.add(expected));
        }
    }

    private static InstrumentMasterSyncedEvent wide(int i) {
        var base=roster(i);
        var rows=new ArrayList<>(base.instruments());
        for(int n=3;n<1024;n++) {
            rows.add(new Instrument(60000+n,base.versionId(),70000+n,"SYN"+n,"SYN",BigDecimal.ZERO,
                    new BigDecimal("0.05"),1,InstrumentType.EQ,"NSE","NSE",true));
        }
        return new InstrumentMasterSyncedEvent(base.versionId(),List.copyOf(rows),base.derivatives());
    }

    @Test void interruptedWideRosterReconcilesAfterFirstSnapshotBatch() throws Exception {
        try(var pg=EmbeddedPostgres.builder().start()) {
            migrate(new JdbcTemplate(pg.getPostgresDatabase()));
            try(var r=new Run(pg.getPostgresDatabase())) {
                r.entered=new CountDownLatch(1);
                r.proceed=new CountDownLatch(1);
                r.pause=501;
                try {
                    for(int i=1;i<=2;i++) {
                        var data=wide(i);
                        r.repo.createMasterVersion(MasterVersionRecord.createInitial(data.versionId(),"fixture://wide"));
                        r.repo.persistAndActivate(data.versionId(),data.instruments(),data.derivatives());
                        r.resolver.reloadCache(data.instruments(),data.derivatives());
                        r.listener.onInstrumentMasterSynced(data);
                        if (i==1) assertTrue(r.entered.await(30,TimeUnit.SECONDS));
                        assertFalse(r.authority.ready(data.versionId()));
                        assertEquals(0,r.count());
                    }
                } finally {r.pause=0;r.proceed.countDown();}
                r.join();
                assertTrue(r.authority.ready(roster(2).versionId()));
            }
            try(var r=new Run(pg.getPostgresDatabase())) {
                r.restart();
                assertEquals(1024,r.count());
                var ids=r.delegate.buildFullSnapshot().entries().stream().collect(java.util.stream.Collectors.toMap(
                        MappingSnapshotEntry::providerInstrumentId,MappingSnapshotEntry::canonicalInstrumentId));
                assertEquals(1024,ids.size());
                assertEquals(expected(2).toString(),ids.remove("50001"));
                assertNull(ids.get("50101"));
                for(var e:wide(2).instruments()) {
                    if (e.instrumentToken()==50001) continue;
                    var key="NSE|NSE|EQUITY|"+e.name()+"||||"+e.tradingSymbol();
                    assertEquals(UUID.nameUUIDFromBytes(key.getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString(),
                            ids.remove(Long.toString(e.instrumentToken())));
                }
                assertTrue(ids.isEmpty());
                assertEquals(1,r.db.queryForObject("SELECT count(*) FROM instrument_master_snapshot_runs WHERE total_persisted=1024",Integer.class));
                System.out.println("R22 WIDE 1024,501,1024,0,0,1");
            }
        }
    }

    @Test void twoIndicesAndFutureRequireIndependentDatedApproval() throws Exception {
        try (var pg=EmbeddedPostgres.builder().start()) {
            var sql=new JdbcTemplate(pg.getPostgresDatabase());
            migrate(sql);
            sql.execute(migration("V62__historical_contract_authority"));
            try (var r=new Run(pg.getPostgresDatabase())) {
                var v=UUID.randomUUID();
                var day=LocalDate.now(ZoneId.of("Asia/Kolkata"));
                var expiry=day.plusDays(17);
                var tick=new BigDecimal("0.05");
                var instruments=List.of(
                        new Instrument(51001,v,101,"NIFTY 50","NIFTY 50",BigDecimal.ZERO,tick,1,
                                InstrumentType.INDEX,"INDICES","NSE",true),
                        new Instrument(51002,v,102,"INDIA VIX","INDIA VIX",BigDecimal.ZERO,tick,1,
                                InstrumentType.INDEX,"INDICES","NSE",true),
                        new Instrument(51003,v,103,"FUTURE","NIFTY",BigDecimal.ZERO,tick,65,
                                InstrumentType.FUT,"NFO-FUT","NFO",true));
                var futures=List.of(new DerivativeContract(51003,v,"NIFTY",expiry,null,null,65,tick,
                        "FUTURES","FUTURE","NFO"));
                r.repo.createMasterVersion(MasterVersionRecord.createInitial(v,"fixture://indices"));
                r.repo.persistAndActivate(v,instruments,futures);
                r.resolver.reloadCache(instruments,futures);
                r.listener.onInstrumentMasterSynced(new InstrumentMasterSyncedEvent(v,instruments,futures));
                r.join();
                assertTrue(r.authority.ready(v));
                var source=r.ctx.getBean(InstrumentMasterSnapshotRepository.class);
                var run=source.startRun(ProviderName.DHAN,day);
                var entries=new ArrayList<InstrumentMasterSnapshotRepository.PendingEntry>();
                var csv="""
                        SEM_EXM_EXCH_ID,SEM_SEGMENT,SEM_SMST_SECURITY_ID,SEM_INSTRUMENT_NAME,SEM_TRADING_SYMBOL,SEM_LOT_UNITS,SEM_EXPIRY_DATE,SEM_STRIKE_PRICE,SEM_OPTION_TYPE,SEM_TICK_SIZE
                        NSE,I,1,INDEX,NIFTY 50,1,,,,5
                        NSE,I,2,INDEX,INDIA VIX,1,,,,5
                        NSE,D,1,FUTIDX,NIFTY-F,65,%s,,,5
                        """.formatted(expiry);
                com.marketdata.instrument.dhan.DhanScripMasterParser.parse(new java.io.ByteArrayInputStream(
                        csv.getBytes(java.nio.charset.StandardCharsets.UTF_8)),e -> entries.add(
                        new InstrumentMasterSnapshotRepository.PendingEntry(
                                Long.toString(e.key().compositeToken()),e.attributes())));
                source.completeRun(run,3,source.appendEntries(run,ProviderName.DHAN,day,entries));
                var history=new HistoricalContracts(sql);
                var start=sql.queryForObject("SELECT clock_timestamp()",java.sql.Timestamp.class);
                var end=java.sql.Timestamp.from(start.toInstant().plusNanos(1000));
                for (int key=1;key<=3;key++) {
                    var token=51000L+key;
                    var kite=history.resolve(ProviderName.KITE,token,start.toInstant(),end.toInstant()).orElseThrow();
                    var activation=kite.bindings().getFirst().activation();
                    assertEquals(key==3 ? InstrumentClass.FUTURE : InstrumentClass.INDEX,kite.instrument().instrumentClass());
                    assertEquals(instruments.get(key-1).tradingSymbol(),kite.instrument().tradingSymbol());
                    assertTrue(history.resolve(ProviderName.DHAN,token,start.toInstant(),end.toInstant()).isEmpty());
                    if (key==1) assertThrows(org.springframework.dao.DataAccessException.class,() -> sql.queryForObject(
                            "SELECT approve_dhan_chart(?,51001,?,'IDX_I',2,'INDEX',?,?,'wrong index')",
                            java.sql.Timestamp.class,activation,run,start,end));
                    sql.queryForObject("SELECT approve_dhan_chart(?,?,?,?,?,?,?,?,'fixture:exchange-pair')",
                            java.sql.Timestamp.class,activation,token,run,key==3?"NSE_FNO":"IDX_I",key==3?1:key,
                            key==3?"FUTIDX":"INDEX",start,end);
                    var dhan=history.resolve(ProviderName.DHAN,token,start.toInstant(),end.toInstant()).orElseThrow();
                    assertEquals(kite.instrument(),dhan.instrument());
                    assertEquals(key==3?expiry:null,dhan.instrument().expiryDate());
                    assertEquals(key==3?"NSE_FNO":"IDX_I",dhan.bindings().getFirst().segment());
                }
            }
        }
    }
}
