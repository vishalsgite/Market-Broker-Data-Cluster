package com.marketdata.instrument.service;

import com.marketdata.instrument.canonical.*;
import com.marketdata.instrument.contractspec.*;
import com.marketdata.instrument.kite.KiteInstrumentMappingSyncService;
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

class MasterOverlapTest {
    @EnableTransactionManagement
    static class Transactions {}
    static String migration(String name) throws Exception {
        return Files.readString(Path.of("src/main/resources/db/migration/"+name+".sql"));
    }
    static void migrate(JdbcTemplate db) throws Exception {
        String base=migration("V1__initial_schema");
        db.execute(base.substring(base.indexOf("CREATE TABLE IF NOT EXISTS instrument_master_versions")));
        for (var name:List.of("V3__instrument_master","V11__canonical_instrument_mapping","V16__provider_instrument_master_snapshots"))
            db.execute(migration(name));
        String specs=migration("V41__reference_data_foundation");
        db.execute(specs.substring(specs.indexOf("CREATE TABLE instrument_contract_spec_versions"),
                specs.indexOf("CREATE TABLE corporate_actions")));
        db.execute(migration("V47__allow_nontradable_index_sizes"));
    }

    static InstrumentMasterSyncedEvent roster(int i) {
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
    static UUID expected(int i) {
        var o=roster(i).derivatives().getFirst();
        String key="NFO|NFO-OPT|OPTION|NIFTY|"+o.expiryDate()+"|"+o.strikePrice()+"|"+o.optionType()+"|"+o.tradingSymbol();
        return UUID.nameUUIDFromBytes(key.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    static class Run implements AutoCloseable {
        final AnnotationConfigApplicationContext ctx=new AnnotationConfigApplicationContext();
        final InMemoryInstrumentResolver resolver=new InMemoryInstrumentResolver();
        final InstrumentRepository repo;
        final JdbcTemplate db;
        final CanonicalInstrumentMappingService delegate;
        final BlockingQueue<Thread> workers=new LinkedBlockingQueue<>();
        final AtomicInteger counter=new AtomicInteger();
        volatile int pause, fault, halt;
        volatile CountDownLatch entered, proceed;
        final KiteInstrumentMappingSyncService listener;
        final com.zaxxer.hikari.HikariDataSource pool=new com.zaxxer.hikari.HikariDataSource();
        Run(javax.sql.DataSource dataSource) {
            pool.setDataSource(dataSource);
            db=new JdbcTemplate(pool);
            ctx.register(Transactions.class);
            ctx.registerBean(DataSourceTransactionManager.class,()->new DataSourceTransactionManager(pool));
            ctx.registerBean(NamedParameterJdbcTemplate.class,()->new NamedParameterJdbcTemplate(pool));
            ctx.register(JdbcInstrumentRepository.class,JdbcCanonicalInstrumentRepository.class,
                    JdbcProviderInstrumentMappingRepository.class,CanonicalInstrumentMappingServiceImpl.class,
                    JdbcInstrumentMasterSnapshotRepository.class,JdbcInstrumentContractSpecHistoryRepository.class);
            ctx.refresh();
            repo=ctx.getBean(InstrumentRepository.class);
            delegate=ctx.getBean(CanonicalInstrumentMappingService.class);
            var controlled=(CanonicalInstrumentMappingService)Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[]{CanonicalInstrumentMappingService.class},(p,m,a)->{
                        int n=m.getName().equals("registerMapping")?counter.incrementAndGet():-1;
                        if (n==1) workers.add(Thread.currentThread());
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
        }
        void activate(int id) {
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
            var thread=workers.poll(15,TimeUnit.SECONDS);
            assertNotNull(thread);
            assertTrue(thread.join(Duration.ofSeconds(30)));
        }
        void run(int id) throws Exception { start(id); join(); }
        void restart() throws Exception {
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
        }
        void overlap(int count,List<String> failed) throws Exception {
            activate(1);
            entered=new CountDownLatch(1);
            proceed=new CountDownLatch(1);
            pause=1;
            var log=(ch.qos.logback.classic.Logger)org.slf4j.LoggerFactory.getLogger(KiteInstrumentMappingSyncService.class);
            var ignored=new CountDownLatch(count-1);
            var appender=new ch.qos.logback.core.AppenderBase<ch.qos.logback.classic.spi.ILoggingEvent>(){
                protected void append(ch.qos.logback.classic.spi.ILoggingEvent e){
                    if(e.getFormattedMessage().contains("ignoring request")) ignored.countDown();
                }
            };
            log.addAppender(appender);
            appender.start();
            try {
                start(1);
                assertTrue(entered.await(15,TimeUnit.SECONDS));
                for (int n=2;n<=count;n++) {activate(n);listener.onInstrumentMasterSynced(roster(n));}
                assertTrue(ignored.await(10,TimeUnit.SECONDS));
            } finally {pause=0;proceed.countDown();log.detachAppender(appender);}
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
                r.activate(1);r.run(1);r.activate(2);r.run(2);r.activate(1);r.run(1);
                r.inspect("D",1,failures);
                r.run(2);r.inspect("E",1,failures);
                for(int j=1;j<=3;j++){
                    r.activate(4+j);r.fault=j;r.run(4+j);r.fault=0;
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
                System.out.println("R22 CHILD activeBeforeRestart="+r.count());
                r.restart();r.inspect("F",9,failures);
            }
        }
        assertEquals(List.of(),failures);
    }
}
