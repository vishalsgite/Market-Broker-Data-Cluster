package com.marketdata.connectivity.ownership;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership.Role;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

public class GatewayGenerationTest {
    @TempDir Path dir;

    public static LiveGatewayOwnership gateway(JdbcTemplate jdbc) {
        var properties = mock(ApplicationProperties.class);
        when(properties.provider()).thenReturn(mock(ApplicationProperties.Provider.class));
        return new LiveGatewayOwnership(jdbc, Role.GATEWAY, properties, false);
    }

    public static int fence(JdbcTemplate jdbc, UUID owner, long generation) throws Exception {
        var sql = new ClassPathResource("db/operator/fence-gateway.sql").getContentAsString(UTF_8);
        return new NamedParameterJdbcTemplate(jdbc).update(sql,
                Map.of("owner", owner, "generation", generation, "receipt", UUID.randomUUID()));
    }

    private static UUID id(JdbcTemplate jdbc) {
        return jdbc.queryForObject("select owner_id from live_gateway_ownership", UUID.class);
    }

    private static JdbcTemplate database(EmbeddedPostgres pg, boolean migrate) {
        var ds = pg.getPostgresDatabase();
        new ResourceDatabasePopulator(new ClassPathResource("db/migration/V45__live_gateway_ownership.sql")).execute(ds);
        if (migrate) upgrade(new JdbcTemplate(ds));
        return new JdbcTemplate(ds);
    }

    private static void upgrade(JdbcTemplate jdbc) {
        new ResourceDatabasePopulator(new ClassPathResource("db/migration/V54__gateway_generation.sql"))
                .execute(Objects.requireNonNull(jdbc.getDataSource()));
    }

    @Test void passiveRolesNeverClaimOrPromote() {
        var sql=mock(JdbcTemplate.class);
        var p=mock(ApplicationProperties.class);
        when(p.provider()).thenReturn(mock(ApplicationProperties.Provider.class));
        for(var role:List.of(Role.HISTORICAL,Role.STANDBY)){
            var a=new LiveGatewayOwnership(sql,role,p,false);
            a.initialize();
            a.checkRegistration();
            assertFalse(a.acceptsLiveWork());
            assertThrows(IllegalStateException.class,a::requireLiveWork);
            assertThrows(IllegalStateException.class,()->new LiveGatewayOwnership(sql,role,p,true).initialize());
        }
        verifyNoInteractions(sql);
    }

    @Test void upgradePreservesOccupiedClaimAndBlocksRawDeletionAndOldInsert() throws Exception {
        try (var pg = EmbeddedPostgres.builder().start()) {
            var sql = database(pg,false);
            var old = UUID.randomUUID();
            sql.update("insert into live_gateway_ownership values (true,?)", old);
            upgrade(sql);
            assertEquals(old,id(sql));
            assertThrows(IllegalStateException.class, gateway(sql)::initialize);
            assertEquals(0, fence(sql, old, 1));
            assertEquals(1, fence(sql, old, 0));
            assertThrows(org.springframework.dao.DataIntegrityViolationException.class, () ->
                    sql.update("insert into live_gateway_ownership(singleton,owner_id) values(true,?)", UUID.randomUUID()));
            var current = gateway(sql);
            current.initialize();
            sql.update("delete from live_gateway_ownership");
            current.checkRegistration();
            assertFalse(current.acceptsLiveWork());
            assertThrows(IllegalStateException.class, gateway(sql)::initialize);
        }
    }

    @Test void pausedCallerCannotCommitAfterSuccessorAndPredecessorStorageIsUnknown() throws Exception {
        try (var pg = EmbeddedPostgres.builder().start()) {
            var sql = database(pg,true);
            var old = gateway(sql);
            old.initialize();
            old.requireLiveWork();
            old.observeCustody(() -> new LiveGatewayOwnership.Custody(2,1,0,true));
            old.checkRegistration();
            var claim = id(sql);
            var tx = new TransactionTemplate(new DataSourceTransactionManager(sql.getDataSource()));
            assertThrows(IllegalStateException.class,old::lockCurrentOwner);
            assertEquals(1, fence(sql, claim, old.generation()));
            var next = gateway(sql);
            next.initialize();
            assertEquals(0, fence(sql, claim, old.generation()));
            assertThrows(IllegalStateException.class, () -> tx.executeWithoutResult(s -> {
                old.lockCurrentOwner();
                sql.update("delete from live_gateway_ownership");
            }));
            old.checkRegistration();
            assertFalse(old.acceptsLiveWork());
            next.checkBatch();
            assertEquals(1L,next.health().getDetails().get("unresolvedPredecessors"));
            next.stopAdmitting();
            assertEquals(2,sql.queryForObject("""
                    select local_pending from gateway_execution where local_gap and unconfirmed=1
                        and disposition_receipt is null
                    """,Integer.class));
        }
    }

    @Test void operatorWaitsForEnclosingMutationAndRollback() throws Exception {
        try (var pg = EmbeddedPostgres.builder().start(); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var sql = database(pg,true);
            var a = gateway(sql);
            a.initialize();
            var claim = id(sql);
            var tx = new TransactionTemplate(new DataSourceTransactionManager(sql.getDataSource()));
            var started = new CountDownLatch(1);
            var release = tx.execute(s -> {
                a.lockCurrentOwner();
                var request = workers.submit(() -> {
                    started.countDown();
                    return fence(sql, claim, a.generation());
                });
                assertDoesNotThrow(() -> { assertTrue(started.await(5,SECONDS)); });
                assertThrows(TimeoutException.class, () -> request.get(150,TimeUnit.MILLISECONDS));
                s.setRollbackOnly();
                return request;
            });
            assertEquals(1,release.get(10,SECONDS));
            assertThrows(IllegalStateException.class,a::checkBatch);
        }
    }

    @Test void expiredLocalBudgetRequiresFreshDatabaseObservationAndOutagesNeverRelease() throws Exception {
        try (var pg = EmbeddedPostgres.builder().start()) {
            var sql = database(pg,true);
            var invalid = gateway(sql);
            ReflectionTestUtils.setField(invalid,"budgetMillis",1L);
            assertThrows(IllegalStateException.class,invalid::initialize);
            var a = gateway(sql);
            a.initialize();
            ReflectionTestUtils.setField(a,"checkedAt",System.nanoTime()-SECONDS.toNanos(60));
            assertFalse(a.acceptsLiveWork());
            a.checkRegistration();
            assertTrue(a.acceptsLiveWork());
            sql.execute("alter table gateway_generation rename to unavailable");
            a.checkRegistration();
            assertFalse(a.acceptsLiveWork());
            sql.execute("alter table unavailable rename to gateway_generation");
            a.checkRegistration();
            assertTrue(a.acceptsLiveWork());
            a.stopAdmitting();
            a.checkRegistration();
            assertFalse(a.acceptsLiveWork());
            assertThrows(IllegalStateException.class,gateway(sql)::initialize);
        }
    }

    @Test void tenContendersAndOneHundredFencedRotations() throws Exception {
        try (var pg = EmbeddedPostgres.builder().start(); var workers = Executors.newFixedThreadPool(10)) {
            var sql = database(pg,true);
            for (int i=1;i<=101;i++) {
                int count = i<=5 ? 10 : 1;
                var gate = new CyclicBarrier(count);
                var results = new ArrayList<Future<LiveGatewayOwnership>>();
                for (int k=0;k<count;k++) {
                    var a = gateway(sql);
                    results.add(workers.submit(() -> {
                        gate.await(20,SECONDS);
                        long start=System.nanoTime();
                        try { a.initialize(); }
                        catch (IllegalStateException occupied) {
                            assertTrue(occupied.getMessage().contains("already exists"));
                            return null;
                        }
                        System.out.printf("ROTATE %d %d %d%n",a.generation(),count,System.nanoTime()-start);
                        return a;
                    }));
                }
                int winners=0;
                for (var result:results) {
                    var winner=result.get(30,SECONDS);
                    if (winner!=null) {
                        assertEquals(i,winner.generation());
                        winners++;
                        winner.stopAdmitting();
                    }
                }
                assertEquals(1,winners);
                assertEquals(1,fence(sql,id(sql),i));
            }
            assertEquals(101,sql.queryForObject("select count(*) from gateway_execution where disposition_receipt is null",Integer.class));
            sql.update("update gateway_generation set high_water=0");
            assertThrows(IllegalStateException.class,gateway(sql)::initialize);
        }
    }

    public static void main(String[] args) throws Exception {
        var jdbc=new JdbcTemplate(new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:"+args[0]+"/postgres","postgres",""));
        var a=gateway(jdbc);
        a.initialize();
        com.marketdata.rustsidecar.nativefeed.GatewayCustodyTest.hold(Path.of(args[1]),a);
    }

    @Test void independentJvmDeathDoesNotAuthorizeTakeover() throws Exception {
        try (var pg=EmbeddedPostgres.builder().start()) {
            var sql=database(pg,true);
            var cp=dir.resolve("cp");
            Files.writeString(cp,"-classpath \""+System.getProperty("java.class.path").replace('\\','/')+"\"",UTF_8);
            var child=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),"@"+cp,
                    GatewayGenerationTest.class.getName(),Integer.toString(pg.getPort()),dir.toString())
                    .redirectErrorStream(true).redirectOutput(dir.resolve("child.log").toFile()).start();
            try {
                long stop=System.nanoTime()+SECONDS.toNanos(60);
                while(!Files.exists(dir.resolve("ready")) && child.isAlive() && System.nanoTime()<stop)
                    Thread.sleep(25);
                assertTrue(Files.exists(dir.resolve("ready")));
                assertThrows(IllegalStateException.class,gateway(sql)::initialize);
            } finally {
                child.destroyForcibly();
                assertTrue(child.waitFor(15,SECONDS));
            }
            assertThrows(IllegalStateException.class,gateway(sql)::initialize);
            assertEquals(1,fence(sql,id(sql),1));
            var next=gateway(sql);
            next.initialize();
            assertEquals(2,next.generation());
            com.marketdata.rustsidecar.nativefeed.GatewayCustodyTest.recover(dir,next);
            assertEquals(1L,next.health().getDetails().get("unresolvedPredecessors"));
        }
    }

    @Test void dhanTransportGapRetainsOwnerWarningWithoutInventingAKiteInterruption() throws Exception {
        try (var pg=EmbeddedPostgres.builder().start()) {
            var db=database(pg,true);
            db.execute(new ClassPathResource("db/migration/V60__candle_coverage_evidence.sql")
                    .getContentAsString(UTF_8));
            var owner=gateway(db);
            owner.initialize();
            owner.dhanTransportInterrupted();
            owner.checkRegistration();
            owner.dhanTransportInterrupted();
            owner.checkRegistration();
            assertEquals(Boolean.TRUE,db.queryForObject("SELECT local_gap FROM gateway_execution",Boolean.class));
            assertEquals("UNRESOLVED",owner.health().getDetails().get("marketCoverage"));
            assertEquals(1,db.queryForObject("""
                    SELECT count(*) FROM candle_coverage_evidence WHERE provider='DHAN'
                    AND reason='TRANSPORT_INTERRUPTED' AND gateway_owner=?
                    """,Integer.class,owner.executionId()));
            String kite="SELECT count(*) FROM candle_coverage_evidence WHERE provider IS NULL OR provider='KITE'";
            assertEquals(0,db.queryForObject(kite,Integer.class));
            owner.coverageLost();
            owner.checkRegistration();
            assertEquals(1,db.queryForObject(kite,Integer.class));
        }
    }

    @Test void rejectedFrameIsCoverageUncertaintyEvenAfterDrainAndReplacement() throws Exception {
        try (var pg=EmbeddedPostgres.builder().start()) {
            var db=database(pg,true);
            var owner=gateway(db);
            owner.initialize();
            var props=mock(ApplicationProperties.class,RETURNS_DEEP_STUBS);
            when(props.ingestion().ringBufferSize()).thenReturn(1);
            var metrics=mock(com.marketdata.ingestion.metrics.IngestionMetricsRecorder.class);
            var buffer=new com.marketdata.ingestion.buffer.BoundedQueueIngestionBuffer(props,metrics);
            var service=new com.marketdata.ingestion.service.MarketDataIngestionServiceImpl(buffer,metrics,owner);
            var frame=com.marketdata.ingestion.parser.KiteObservationTest.frame(184);
            service.handleIncomingBinaryFrame(frame,"synthetic");
            service.handleIncomingBinaryFrame(frame,"synthetic");
            assertEquals(1,buffer.droppedCount());
            assertEquals(1,buffer.drainTo(new java.util.ArrayList<>(),1));
            owner.checkRegistration();
            owner.checkRegistration();
            var gap=db.queryForObject("SELECT local_gap FROM gateway_execution",Boolean.class);
            String state=String.valueOf(owner.health().getDetails().get("marketCoverage"));
            assertEquals(1,fence(db,id(db),owner.generation()));
            var next=gateway(db);
            next.initialize();
            var inherited=next.health().getDetails().get("marketCoverage");
            System.out.printf("D2 RING offers=2 refused=1 queued=%d persisted=%s current=%s inherited=%s%n",
                    buffer.size(),gap,state,inherited);
            assertEquals(Boolean.TRUE,gap);
            assertEquals("UNRESOLVED",state);
            assertEquals("UNRESOLVED",inherited);
        }
    }
}
