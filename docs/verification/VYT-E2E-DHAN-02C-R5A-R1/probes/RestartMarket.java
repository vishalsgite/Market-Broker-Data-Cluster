package com.marketdata.rustsidecar.nativefeed;

import com.marketdata.connectivity.ownership.*;
import com.marketdata.observation.ObservationJournal;
import com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.io.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.admin.Admin;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import static com.marketdata.rustsidecar.nativefeed.RecoveryProof.*;

/** Parent retains every synthetic slot. A real exchange need not replay a single slot. */
public final class RestartMarket {
    static final int RATE=240;
    static final class Gate extends org.springframework.jdbc.datasource.DelegatingDataSource {
        volatile boolean offline;
        Gate(javax.sql.DataSource ds){super(ds);}
        @Override public java.sql.Connection getConnection()throws java.sql.SQLException{
            if(offline)throw new java.sql.SQLTransientConnectionException("fixture unavailable");
            return super.getConnection();
        }
    }

    static NativeWire.Frame next(NativeSettings cfg,int ordinal){
        return NativeWire.Frame.of(cfg,"kite","retained-stream",HexFormat.of().parseHex("000100080000010100002ee1"),
                new com.marketdata.observation.Delivery.Capture(new UUID(5,7),ordinal),
                Instant.ofEpochSecond(1750000000,123456789+ordinal),ordinal);
    }

    static void child(String[] a)throws Exception{
        var cfg=config(Path.of(a[1]),false);
        var ds=new org.postgresql.ds.PGSimpleDataSource();
        ds.setServerNames(new String[]{"127.0.0.1"});
        ds.setPortNumbers(new int[]{Integer.parseInt(a[2])});
        ds.setDatabaseName("postgres");
        ds.setUser("postgres");
        var gate=new Gate(ds);
        var sql=new JdbcTemplate(gate);
        var owner=GatewayGenerationTest.gateway(sql);
        owner.initialize();
        try(var spool=new NativeSpool(cfg,owner::checkBatch)){
            if(a[0].equals("first")){
                spool.seal(List.of(capture(cfg,2),capture(cfg,3)));
                owner.observeCustody(()->new LiveGatewayOwnership.Custody(spool.pending(),0,0,false));
                owner.checkRegistration();
                require(spool.pending()==2);
                System.out.println("MARKET SEALED 2");
                System.out.flush();
                Runtime.getRuntime().halt(72);
            }
            require(spool.coverageGap() && spool.pending()==2 && owner.generation()==2);
            require(((Number)owner.health().getDetails().get("unresolvedPredecessors")).longValue()==1);
            var inbox=new NativeInbox(sql,new ObservationJournal(sql,JSON),cfg,Clock.systemUTC(),owner);
            gate.offline=true;
            require(!inbox.prepare());
            gate.offline=false;
            require(inbox.prepare());
            System.out.println("MARKET DATABASE blocked recovered");
            var brokers=a[3];
            var first=new RustSidecarLifecycleManager(props(brokers),e->{});
            first.configureShadow(cfg);
            first.start();
            try{
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(30)).until(
                        ()->first.currentState()==RustSidecarLifecycleManager.State.HEALTHY);
                require(!first.isReadyForProductionFrames());
                try{spool.stepGroup(first::observeGroup);throw new AssertionError("premature submission");}
                catch(IOException absent){require(spool.pending()==2);}
                var p=first.currentProcessForTesting();
                p.destroyForcibly().onExit().get(20,TimeUnit.SECONDS);
            }finally{first.stop();}
            System.out.println("MARKET MAPPING blocked pending="+spool.pending());
            var current=service(cfg,brokers);
            var metrics=new SimpleMeterRegistry();
            var listener=new NativeConfiguration().nativeListener(cfg,props(brokers),inbox,metrics);
            try(var admin=Admin.create(Map.of("bootstrap.servers",brokers))){
                listener.start();
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(30)).until(
                        ()->listener.getAssignedPartitions()!=null && !listener.getAssignedPartitions().isEmpty());
                owner.checkRegistration();
                require(current.isReadyForProductionFrames() && physical(admin,cfg)==0);
                System.out.println("MARKET READY");
                var input=new BufferedReader(new InputStreamReader(System.in));
                int held=Integer.parseInt(input.readLine());
                // Synthetic replay and continuing source are distinct from locally durable custody.
                int total=held+RATE*3;
                var send=(NativeSpool.BatchSender)frames->{owner.checkBatch();return current.observeGroup(frames);};
                require(spool.stepGroup(send)==2);
                System.out.println("MARKET RESTORED 2");
                int cursor=4;
                for(int i=0;i<total;i+=2) {
                    if(i>=held)require(Integer.parseInt(input.readLine())==i);
                    if(i%100==0)owner.checkRegistration();
                    spool.seal(List.of(next(cfg,cursor++),next(cfg,cursor++)));
                    require(spool.stepGroup(send)==2);
                }
                long expected=2+total;
                require(physical(admin,cfg)==expected && spool.pending()==0 && spool.coverageGap());
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(45)).until(()->OpenLoop.offset(admin,cfg)==expected);
                for(String t:List.of("native_market_evidence","typed_market_observations"))
                    require(sql.queryForObject("select count(*) from "+t,Long.class)==expected);
                require(sql.queryForObject("select count(*) from native_market_evidence where "+
                        "(evidence#>>'{capture,frame}')::bigint<>kafka_offset+2",Integer.class)==0);
                System.out.println("MARKET FINAL "+held+" "+(total-held)+" "+expected+" "+spool.pending()+" "+spool.coverageGap());
            }finally{listener.stop();current.stop();}
        }
    }

    static Process start(String cp,String role,Path dir,int port,String brokers)throws Exception{
        return new ProcessBuilder("java","-Djava.net.preferIPv4Stack=true","-Duser.timezone=UTC","@"+cp,
                RestartMarket.class.getName(),role,dir.toString(),Integer.toString(port),brokers)
                .redirectErrorStream(true).start();
    }

    static void run(String cp)throws Exception{
        Path dir=Files.createTempDirectory("interrupted");
        var cfg=config(dir,false);
        var kafka=new EmbeddedKafkaKraftBroker(1,1,cfg.topic());
        kafka.afterPropertiesSet();
        var brokers=kafka.getBrokersAsString();
        try(var pg=EmbeddedPostgres.builder().setServerConfig("fsync","on").setServerConfig("synchronous_commit","on")
                .setServerConfig("full_page_writes","on").start();var pool=Executors.newCachedThreadPool()){
            var sql=new JdbcTemplate(pg.getPostgresDatabase());
            for(String m:List.of("V45__live_gateway_ownership","V51__typed_market_observations",
                    "V53__native_market_evidence","V54__gateway_generation"))
                sql.execute(Files.readString(Path.of("src/main/resources/db/migration/"+m+".sql")));
            var a=start(cp,"first",dir,pg.getPort(),brokers);
            var output=pool.submit(()->a.inputReader().lines().toList());
            require(a.waitFor(90,TimeUnit.SECONDS) && a.exitValue()==72);
            require(output.get().contains("MARKET SEALED 2"));
            long start=System.nanoTime();
            var id=sql.queryForObject("select owner_id from live_gateway_ownership",UUID.class);
            require(GatewayGenerationTest.fence(sql,id,1)==1);
            long fenced=System.nanoTime();
            var b=start(cp,"second",dir,pg.getPort(),brokers);
            try{
                var ready=new CompletableFuture<Long>();
                var lines=pool.submit(()->{
                    boolean ok=false;
                    try(var in=b.inputReader()){
                        for(String line;(line=in.readLine())!=null;){
                            if(line.startsWith("MARKET ")){
                                long at=System.nanoTime();
                                System.out.println(line+" "+(at-start));
                                if(line.equals("MARKET READY"))ready.complete(at);
                                if(line.startsWith("MARKET FINAL"))ok=true;
                            }else if(line.contains("Exception in thread") || line.contains("RestartMarket.java"))System.err.println(line);
                        }
                    }
                    if(!ok)ready.completeExceptionally(new AssertionError("no result"));
                    return ok;
                });
                var sender=new PrintWriter(b.getOutputStream(),true);
                // Pair schedule at 120 pairs/s. Bound synthetic source retention to 60 seconds.
                int slot=0;
                while(!ready.isDone()){
                    require(slot<RATE*60);
                    long due=(long)slot*1_000_000_000/RATE;
                    while(System.nanoTime()-start<due)LockSupport.parkNanos(due-(System.nanoTime()-start));
                    System.out.println("SLOT "+slot+" "+due+" "+(System.nanoTime()-start)+" held");
                    slot+=2;
                }
                System.out.println("MARKET GAP "+slot+" "+(fenced-start)+" "+(ready.get()-start));
                sender.println(slot);
                for(int i=slot;i<slot+RATE*3;i+=2){
                    long due=(long)i*1_000_000_000/RATE;
                    while(System.nanoTime()-start<due)LockSupport.parkNanos(due-(System.nanoTime()-start));
                    System.out.println("SLOT "+i+" "+due+" "+(System.nanoTime()-start)+" ongoing");
                    sender.println(i);
                }
                require(b.waitFor(180,TimeUnit.SECONDS) && b.exitValue()==0 && lines.get());
            }finally{if(b.isAlive())b.destroyForcibly();}
        }finally{kafka.destroy();}
    }
    public static void main(String[] args)throws Exception{
        if(args.length>1)child(args);else run(args[0]);
    }
}
