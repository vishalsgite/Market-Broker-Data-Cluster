package com.marketdata.connectivity.ownership;

import com.marketdata.candle.reconstruction.*;
import com.marketdata.config.application.*;
import com.marketdata.persistence.batch.TickBatchBuffer;
import com.marketdata.persistence.entity.TickEntity;
import com.marketdata.persistence.repository.TimescaleTickRepository;
import com.marketdata.persistence.writer.AsyncTimescaleBatchWriter;
import com.marketdata.publishing.circuitbreaker.PublisherCircuitBreaker;
import com.marketdata.recovery.replay.SpoolReplayEngine;
import com.marketdata.recovery.checkpoint.CheckpointManager;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.math.BigDecimal;
import java.nio.file.*;
import java.util.*;
import java.time.*;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.test.util.ReflectionTestUtils;
import static com.marketdata.connectivity.ownership.CacheCost.*;
import static org.mockito.Mockito.*;

/** Isolate registration calls with real PostgreSQL and inert business destinations. */
public final class RouteCost {
    static void series(String name,Pool p,Sql s,Runnable call) {
        p.acquire=new Distribution(512);
        s.guard=new Distribution(512);
        var elapsed=new Distribution(100);
        for(int i=0;i<100;i++){
            long t=System.nanoTime();
            call.run();
            elapsed.add(System.nanoTime()-t);
        }
        elapsed.show(name,"route");
        p.acquire.show(name,"connection");
        s.guard.show(name,"registration");
        require(s.guard.index.get()==p.acquire.index.get(),"unexpected authority unit");
        p.acquire=null;
        s.guard=null;
    }
    public static void main(String[] args)throws Exception {
        try(var pg=EmbeddedPostgres.builder().setServerConfig("fsync","on").setServerConfig("synchronous_commit","on")
                .setServerConfig("full_page_writes","on").start();var p=new Pool()){
            p.setDataSource(pg.getPostgresDatabase());
            var s=new Sql(p);
            for(String f:List.of("V45__live_gateway_ownership","V54__gateway_generation"))
                s.execute(Files.readString(Path.of("src/main/resources/db/migration/"+f+".sql")));
            var g=GatewayGenerationTest.gateway(s);
            g.initialize();
            var repo=mock(TimescaleTickRepository.class);
            when(repo.batchInsertTicks(anyList())).thenAnswer(call->{
                require(org.springframework.transaction.support.TransactionSynchronizationManager.isActualTransactionActive(),"outside pin");
                return ((List<?>)call.getArgument(0)).size();
            });
            var mapper=new JacksonConfig().objectMapper();
            var dir=Files.createTempDirectory("routes");
            String db=dir.resolve("db").toString(),second=dir.resolve("second").toString();
            var writer=new AsyncTimescaleBatchWriter(new TickBatchBuffer(64,64),repo,mock(MarketDataMetricsFacade.class),
                    mock(CheckpointManager.class),Runnable::run,mapper,db,second);
            ReflectionTestUtils.setField(writer,"gateway",g);
            var item=new TickEntity(Instant.ofEpochSecond(1750000000),456L,BigDecimal.ONE,
                    2,30L,BigDecimal.ONE,null,null,null,null);
            var circuit=mock(PublisherCircuitBreaker.class);
            when(circuit.allowExecution()).thenReturn(true);
            var fallback=new SpoolReplayEngine(dir.resolve("none").toString(),db,second,mapper,null,circuit,null,repo);
            ReflectionTestUtils.setField(fallback,"gateway",g);
            var sweep=new CommittedCandleReconstruction(mock(CommittedCandleStore.class),null,null,null,null,null,g,
                    Clock.systemUTC(),new DataSourceTransactionManager(p),"5m",1);
            g.checkRegistration();
            series("periodic",p,s,g::checkRegistration);
            series("batch",p,s,g::checkBatch);
            series("ticks32",p,s,()->{
                for(int i=0;i<32;i++)writer.bufferTickForPersistence(item);
                writer.drainAllRemaining();
            });
            series("candleEmpty",p,s,sweep::sweep);
            require(writer.spoolBatchToDisk(Collections.nCopies(32,item)),"write");
            series("fallback32",p,s,()->require(fallback.replayAllSpooledFiles(false).eventsReplayed()==32,"replay"));
            require(g.acceptsLiveWork(),"owner");
        }
    }
}
