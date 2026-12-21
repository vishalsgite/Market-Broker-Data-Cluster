package com.marketdata.rustsidecar.nativefeed;

import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.observation.*;
import com.marketdata.rustsidecar.config.RustSidecarProperties;
import com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager;
import com.marketdata.rustsidecar.protocol.ControlMessage;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.net.ServerSocket;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.concurrent.locks.LockSupport;
import java.nio.*;
import java.nio.file.*;
import java.lang.management.ManagementFactory;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.TopicPartition;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import static org.mockito.Mockito.*;

/** Scheduled independently of admission. SQL times are upper bounds sampled after commit. */
public final class OpenLoop {
    static byte[] sample(int security,int i,String mode) {
        int code=switch(mode) {
            case "oi" -> 5;
            case "ticker" -> 2;
            case "quote" -> 4;
            case "full" -> 8;
            default -> new int[]{5,2,4,8}[i%4];
        };
        int n=switch(code){case 5->12;case 2->16;case 4->50;default->162;};
        var b=ByteBuffer.allocate(n).order(ByteOrder.LITTLE_ENDIAN)
                .put((byte)code).putShort((short)n).put((byte)2).putInt(security);
        if(code==5) return b.putInt(i).array();
        b.putFloat(120.25f);
        if(code==2)return b.putInt(1750000000).array();
        b.putShort((short)1).putInt(1750000000).putFloat(120).putInt(i).putInt(50).putInt(60);
        if(code==8)b.putInt(i).putInt(i+100).putInt(0);
        b.putFloat(110).putFloat(0).putFloat(130).putFloat(90);
        if(code==8)for(int j=0;j<5;j++)
            b.putInt(1).putInt(2).putShort((short)1).putShort((short)1).putFloat(119-j).putFloat(121+j);
        return b.array();
    }

    static long pct(long[] a,int p){return a[(a.length*p-1)/100]/1000;}
    static long gc(){return ManagementFactory.getGarbageCollectorMXBeans().stream()
            .mapToLong(b->b.getCollectionTime()).sum();}
    static long offset(Admin a,NativeSettings s)throws Exception {
        var m=a.listConsumerGroupOffsets(s.group()).partitionsToOffsetAndMetadata().get(5,TimeUnit.SECONDS)
                .get(new TopicPartition(s.topic(),0));
        return m==null?0:m.offset();
    }
    static long schedule(long start,int i,int rate) {return start+i*1_000_000_000L/rate;}
    static void run(int rate,int seconds,String mode,int instruments,NativeSettings cfg,NativeRelay relay,
                    NativeSpool spool,JdbcTemplate sql,Admin admin,long base,ExecutorService writers) throws Exception {
        int n=rate*seconds;
        long[] admit=new long[n],persist=new long[n];
        int[] indices=new int[n];
        Arrays.fill(indices,-1);
        var latch=new CountDownLatch(n);
        var accepted=new AtomicInteger();
        var allocated=new LongAdder();
        var bean=(com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();
        long cpu=ProcessHandle.current().info().totalCpuDuration().orElseThrow().toMillis(),gc0=gc();
        long firstAck=spool.acknowledgements();
        long start=System.nanoTime()+25_000_000, end=schedule(start,n,rate);
        var feeder=Thread.ofPlatform().start(()->{
            for(int j=0;j<n;j++) {
                int i=j;
                long scheduled=schedule(start,i,rate), remain;
                while((remain=scheduled-System.nanoTime())>0)LockSupport.parkNanos(remain);
                try {
                    writers.execute(()->{
                        long mem=bean.getCurrentThreadAllocatedBytes();
                        try {
                            int id=i%instruments+1;
                            if(relay.admit(sample(id,i,mode),"test-"+id,"dhan",
                                    new Delivery.Capture(new UUID(1,1),base+i+1),
                                    Instant.ofEpochSecond(1750000000).plusNanos(base+i),scheduled)){
                                admit[i]=System.nanoTime()-scheduled;
                                accepted.incrementAndGet();
                            }
                        } finally {
                            allocated.add(bean.getCurrentThreadAllocatedBytes()-mem);
                            latch.countDown();
                        }
                    });
                } catch(RejectedExecutionException refused){latch.countDown();}
            }
        });
        int count=0,on=0,high=0;
        long ackAtWindow=0;
        long[] lag=new long[seconds];
        long last=base-1,peakBytes=0,ackTime=0;
        while(true){
            if(System.nanoTime()-end>TimeUnit.SECONDS.toNanos(Integer.getInteger("drainSeconds",100)))throw new AssertionError("timeout "+count+" "+spool.pending());
            long before=last;
            long acked=spool.acknowledgements()-firstAck;
            long elapsed=System.nanoTime()-start;
            if(elapsed<seconds*1_000_000_000L){
                ackAtWindow=acked;
                if(elapsed>=0) lag[(int)(elapsed/1_000_000_000L)]=Math.max(0,elapsed*rate/1_000_000_000L-count);
            }
            int[] size={0};
            sql.query("select (evidence#>>'{capture,frame}')::bigint from native_market_evidence where kafka_offset>? order by kafka_offset",
                    (RowCallbackHandler)rs->indices[size[0]++]=(int)(rs.getLong(1)-base-1),before);
            long now=System.nanoTime();
            for(int j=0;j<size[0];j++){
                int i=indices[j];
                if(persist[i]!=0)throw new AssertionError("duplicate");
                persist[i]=now-schedule(start,i,rate);
                if(now<=end)on++;
                count++;
                last++;
            }
            high=Math.max(high,accepted.get()-count);
            peakBytes=Math.max(peakBytes,spool.bytes());
            if(latch.getCount()==0 && spool.pending()==0 && spool.acknowledgements()-firstAck==accepted.get()){
                if(ackTime==0)ackTime=now;
                if(count==accepted.get() && offset(admin,cfg)==base+count)break;
            }
            Thread.sleep(10);
        }
        feeder.join();
        long total=(System.nanoTime()-start)/1_000_000;
        long used=ProcessHandle.current().info().totalCpuDuration().orElseThrow().toMillis()-cpu;
        long typed=sql.queryForObject("select count(*) from typed_market_observations",Long.class)-base;
        if(count!=typed || accepted.get()!=count) throw new AssertionError("count "+count+" typed "+typed+" expected "+n);
        long admittedOn=java.util.stream.IntStream.range(0,n).filter(i->admit[i]>0 && schedule(start,i,rate)+admit[i]<=end).count();
        var footprint=sql.queryForMap("select pg_total_relation_size('native_market_evidence') native_bytes, pg_total_relation_size('typed_market_observations') typed_bytes");
        System.out.printf("EXTRA rate=%d ackDuring=%d nativeBytes=%s typedBytes=%s lag=%s%n", rate,ackAtWindow,
                footprint.get("native_bytes"),footprint.get("typed_bytes"),Arrays.toString(lag).replace(" ",""));
        if(count!=n) {
            System.out.printf("OVERLOAD offered=%d refused=%d committed=%d schedule=%d%n",n,n-count,count,rate);
            long[] validA=Arrays.stream(admit).filter(t->t>0).sorted().toArray();
            long[] validD=Arrays.stream(persist).filter(t->t>0).sorted().toArray();
            System.arraycopy(validA,0,admit,0,count);
            System.arraycopy(validD,0,persist,0,count);
        }
        Arrays.sort(admit,0,count);Arrays.sort(persist,0,count);
        System.out.printf(Locale.ROOT,"LOOP %s %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d%n",
                mode,rate,n,accepted.get(),admittedOn,spool.acknowledgements()-firstAck,count,typed,on,count-on,
                total,(ackTime-start)/1000000,high,peakBytes,pct(Arrays.copyOf(admit,count),50),pct(Arrays.copyOf(admit,count),95),pct(Arrays.copyOf(admit,count),99),pct(Arrays.copyOf(admit,count),100),
                pct(Arrays.copyOf(persist,count),50),pct(Arrays.copyOf(persist,count),95),pct(Arrays.copyOf(persist,count),99),pct(Arrays.copyOf(persist,count),100),used,allocated.sum()/n,gc()-gc0,
                Runtime.getRuntime().totalMemory()-Runtime.getRuntime().freeMemory());
    }

    public static void main(String[] args)throws Exception {
        int instruments=Integer.parseInt(args[0]);
        var bindings=new ArrayList<NativeSettings.Binding>();
        var entries=new ArrayList<ControlMessage.MappingEntry>();
        for(int i=1;i<=instruments;i++){
            var id=new UUID(1,i);
            bindings.add(new NativeSettings.Binding("DHAN",i,2,id,"X","S",0));
            entries.add(new ControlMessage.MappingEntry("dhan",8589934592L+i,id.toString()));
        }
        var dir=Files.createTempDirectory("bounded-offline-");
        var cfg=new NativeSettings(dir,"offline-native","offline-group",new UUID(2,3),1,bindings,
                1024,4096,8192,33554432,67108864,64,20000,2,250,1000,4000);
        if(Boolean.getBoolean("grouped"))
            cfg=(NativeSettings)NativeSettings.class.getMethod("grouped",int.class,int.class,int.class)
                    .invoke(cfg,8,1200,128);
        var owner=mock(LiveGatewayOwnership.class);
        when(owner.acceptsLiveWork()).thenReturn(true);
        var broker=new EmbeddedKafkaKraftBroker(1,1,cfg.topic());
        broker.afterPropertiesSet();
        try(var pg=EmbeddedPostgres.builder().start();var pool=new HikariDataSource();
            var admin=Admin.create(Map.of("bootstrap.servers",broker.getBrokersAsString()));
            var writers=new ThreadPoolExecutor(12,12,0,TimeUnit.SECONDS,new ArrayBlockingQueue<>(8192))){
            pool.setDataSource(pg.getPostgresDatabase());
            var jdbc=new JdbcTemplate(pool);
            for(String m:List.of("V51__typed_market_observations","V53__native_market_evidence"))
                jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/"+m+".sql")));
            int port;
            try(var socket=new ServerSocket(0)){port=socket.getLocalPort();}
            var props=new RustSidecarProperties(true,Path.of("rust/target/release/rust-sidecar").toAbsolutePath().toString(),
                    "127.0.0.1",port,broker.getBrokersAsString(),"unused",Duration.ofSeconds(20),Duration.ofSeconds(25),0,null,null);
            var manager=new RustSidecarLifecycleManager(props,e->{});
            var metrics=new SimpleMeterRegistry();
            var inbox=new NativeInbox(jdbc,new ObservationJournal(jdbc,new ObjectMapper().findAndRegisterModules()),cfg,Clock.systemUTC());
            var listener=new NativeConfiguration().nativeListener(cfg,props,inbox,metrics);
            try(var spool=new NativeSpool(cfg)){
                manager.configureShadow(cfg);
                manager.start();
                for(int i=0;i<300 && manager.currentState()!=RustSidecarLifecycleManager.State.HEALTHY;i++)Thread.sleep(50);
                manager.pushMappingSnapshot(1,entries);
                manager.markMappingSynced();
                listener.start();
                try(var relay=new NativeRelay(cfg,spool,manager,owner,metrics)){
                    long base=0;
                    for(String spec:Arrays.copyOfRange(args,1,args.length)){
                        var v=spec.split("/");
                        int rate=Integer.parseInt(v[1]),seconds=Integer.parseInt(v[2]);
                        run(rate,seconds,v[0],instruments,cfg,relay,spool,jdbc,admin,base,writers);
                        base+=rate*seconds;
                        if (offset(admin,cfg)!=base) break;
                    }
                }
            } finally {listener.stop();manager.stop();}
        } finally {broker.destroy();}
    }
}
