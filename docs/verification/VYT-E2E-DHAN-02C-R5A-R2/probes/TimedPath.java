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

import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.rust.*;
import com.marketdata.connectivity.websocket.DhanWebSocketFrameListener;
import com.marketdata.ingestion.buffer.IngestionRingBuffer;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.ingestion.service.MarketDataIngestionServiceImpl;
import java.net.http.*;
import java.io.*;
import java.nio.charset.StandardCharsets;

public final class TimedPath {
    static Object gap(NativeSpool spool){
        try{return spool.getClass().getMethod("coverageGap").invoke(spool);}
        catch(ReflectiveOperationException old){return "untracked";}
    }
    static int poolStats(JdbcTemplate sql){
        return ((HikariDataSource)sql.getDataSource()).getHikariPoolMXBean().getActiveConnections();
    }
    static int serial;
    static final class Commits {
        volatile long completed;
        final ConcurrentLinkedQueue<long[]> transactions=new ConcurrentLinkedQueue<>();
        void record(long offset,int size,long start,long end) {
            transactions.add(new long[]{offset,size,start,end});
            completed+=size;
        }
    }
    static final Commits commits=new Commits();
    static Path file(String suffix){return Path.of(System.getProperty("out")+"-"+serial+"."+suffix);}
    @SuppressWarnings("unchecked")
    static void instrument(org.springframework.kafka.listener.ContainerProperties p) {
        var actual=(org.springframework.kafka.listener.BatchMessageListener<String,String>)p.getMessageListener();
        p.setMessageListener((org.springframework.kafka.listener.BatchMessageListener<String,String>) records->{
            long t=System.nanoTime();
            actual.onMessage(records);
            if(!records.isEmpty()) commits.record(records.getFirst().offset(),records.size(),t,System.nanoTime());
        });
    }
    static int instrument(byte[] b){return ByteBuffer.wrap(b).order(ByteOrder.LITTLE_ENDIAN).getInt(4);}
    static void require(boolean ok,String why) {if(!ok)throw new AssertionError(why);}
    static long offset(Admin a,NativeSettings s)throws Exception{return OpenLoop.offset(a,s);}
    static double timer(SimpleMeterRegistry m,String name){
        var t=m.find("native.shadow."+name).timer();
        return t==null?0:t.totalTime(TimeUnit.MICROSECONDS);
    }
    static double counter(SimpleMeterRegistry m,String result){
        var t=m.find("native.shadow.spool").tag("result",result).counter();
        return t==null?0:t.count();
    }

    static void percent(String kind,long[] input){
        long[] a=Arrays.stream(input).filter(x->x>0).sorted().toArray();
        if(a.length==0)return;
        System.out.print("DIST "+kind+" "+a.length);
        for(double p:new double[]{.5,.95,.99,.999,1})System.out.print(" "+a[(int)Math.ceil(p*a.length)-1]/1000);
        System.out.println();
    }

    // RFC 6455 server on IPv4 loopback only. TCP write pressure is measured separately.
    static void serve(ServerSocket server,byte[][] tape,int lane,int lanes,long start,long[] scheduled,
                      long[] offered,CountDownLatch done,CountDownLatch closed) throws Exception {
        try(var s=server.accept()){
            s.setTcpNoDelay(true);
            var in=new BufferedReader(new InputStreamReader(s.getInputStream(),StandardCharsets.US_ASCII));
            String key="";
            for(String line;!(line=in.readLine()).isEmpty();)
                if(line.toLowerCase(Locale.ROOT).startsWith("sec-websocket-key:"))key=line.split(":")[1].trim();
            var accept=java.security.MessageDigest.getInstance("SHA-1").digest(
                    (key+"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(StandardCharsets.US_ASCII));
            var out=new DataOutputStream(new BufferedOutputStream(s.getOutputStream()));
            out.writeBytes("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: "
                    +Base64.getEncoder().encodeToString(accept)+"\r\n\r\n");
            out.flush();
            for(int i=lane;i<tape.length;i+=lanes){
                long wait;
                while((wait=scheduled[i]-System.nanoTime())>0)LockSupport.parkNanos(wait);
                offered[i]=Math.max(1,System.nanoTime()-scheduled[i]);
                byte[] data=tape[i];
                int part=i%13==0?6:0;
                if(part!=0){out.writeByte(2);out.writeByte(part);out.write(data,0,part);}
                out.writeByte(part==0?130:128);
                int len=data.length-part;
                if(len<126)out.writeByte(len);
                else {out.writeByte(126);out.writeShort(len);}
                out.write(data,part,len);
                out.flush();
            }
            require(done.await(200,TimeUnit.SECONDS),"listener deadline");
            // The first connection in the reconnect fixture was superseded mid-stream.
            // Preserve the pressure fixture's unclean TCP shutdown as a separate case.
            if (tape.length==scheduled.length && !Boolean.getBoolean("abruptEnd")) {
                out.writeByte(0x88);
                out.writeByte(2);
                out.writeShort(1000);
                out.flush();
                require(closed.await(10,TimeUnit.SECONDS),"no normal close");
            }
        }
    }

    static void run(int rate,int seconds,String mode,int instruments,NativeSettings cfg,NativeRelay relay,
                    NativeSpool spool,JdbcTemplate sql,Admin admin,long base,RustFrameForwardingBridge bridge,
                    SimpleMeterRegistry registry,int lanes)throws Exception {
        int n=rate*seconds;
        long[] scheduled=new long[n],offered=new long[n],arrived=new long[n],callback=new long[n],sqlTime=new long[n];
        byte[][] tape=new byte[n][];
        var generator=new TransitionTape(instruments,rate,mode.equals("hot"));
        serial++;
        if (mode.equals("dominant") || mode.equals("shift")) {
            var scopes=new TransitionTape[instruments];
            Arrays.setAll(scopes,k->new TransitionTape(1,rate,false));
            int[] counts=new int[instruments];
            for(int i=0;i<n;i++){
                int focus=mode.equals("shift")?i/(rate*2)%instruments:0;
                int k=i%5==4?(i/5)%instruments:focus;
                counts[k]++;
                tape[i]=scopes[k].next(i);
                ByteBuffer.wrap(tape[i]).order(ByteOrder.LITTLE_ENDIAN).putInt(4,k+1);
            }
            for(int k=0;k<instruments;k++){
                require(counts[k]>=32,"insufficient minority traffic");
                scopes[k].verify(false);
            }
        } else {
            for(int i=0;i<n;i++)tape[i]=generator.next(i);
            if(seconds>=60)generator.verify(false);
        }
        long a0=spool.acknowledgements(),f0=spool.flushes(),w0=spool.flushNanos();
        double m0=timer(registry,"admission"),p0=timer(registry,"reconciliation"),s0=timer(registry,"sql.commit");
        long sel=spool.selectionNanos(),val=spool.validationNanos(),ret=spool.retirementNanos(),reads=spool.reads();
        double ipc=timer(registry,"ipc"),nativeTime=timer(registry,"native.request");
        double submitted=registry.counter("native.shadow.submitted").count();
        double frames=registry.counter("native.shadow.frames").count();
        double ok0=counter(registry,"admitted"),no0=counter(registry,"refused");
        var bean=(com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();
        long cpu=ProcessHandle.current().info().totalCpuDuration().orElseThrow().toMillis();
        long gc0=OpenLoop.gc();
        var allocated=new LongAdder();
        var dropped=new AtomicLong();
        var done=new CountDownLatch(n);
        var closed=new CountDownLatch(lanes);
        var lastSeq=new int[lanes];
        var map=new HashMap<String,Integer>();
        var byLane=new ArrayList<NavigableMap<Long,Integer>>();
        var servers=new ArrayList<Future<?>>();
        boolean replacing=mode.equals("reconnect");
        if(replacing)require(lanes==1,"single lane reconnect fixture");
        var cut=new CountDownLatch(replacing?n/2:0);
        var clients=new ArrayList<WebSocket>();
        var heartbeat=mock(HeartbeatMonitor.class,withSettings().stubOnly());
        long start=System.nanoTime()+TimeUnit.SECONDS.toNanos(2),end=start+seconds*1_000_000_000L;
        for(int i=0;i<n;i++)scheduled[i]=start+Cutoff.scheduled(i,rate,mode.equals("burst")?64:1);
        try(var pool=Executors.newFixedThreadPool(replacing?2:lanes);var http=HttpClient.newHttpClient();
            AutoCloseable cleanup=()->{
                for(var client:clients)client.abort();
                pool.shutdownNow();
            }){
            for(int j=0;j<lanes;j++){
                final int lane=j;
                var socket=new ServerSocket(0,1,java.net.InetAddress.getByName("127.0.0.1"));
                servers.add(pool.submit(()->{try(socket){serve(socket,replacing?Arrays.copyOf(tape,n/2):tape,lane,lanes,start,scheduled,offered,done,closed);}return null;}));
                String name="synthetic-"+lane;
                var conn=new WebSocketConnection(new ConnectionIdentifier(name));
                var times=new ConcurrentSkipListMap<Long,Integer>();
                byLane.add(times);
                class Handler extends DhanWebSocketFrameListener {
                    int i;
                    Handler(int initial) {
                        super(conn,heartbeat,()->{},bridge,reason->{throw new AssertionError("control");},dropped);
                        i=initial;
                    }
                    @Override public CompletionStage<?> onClose(WebSocket socket,int status,String reason) {
                        var result=super.onClose(socket,status,reason);
                        if(status==1000 && conn.getSocket()==socket)closed.countDown();
                        return result;
                    }
                    public CompletionStage<?> onBinary(WebSocket ws,ByteBuffer bytes,boolean last) {
                        if(replacing && conn.getSocket()!=ws)return super.onBinary(ws,bytes,last);
                        long mem=bean.getCurrentThreadAllocatedBytes(),begin=System.nanoTime();
                        if(last){
                            arrived[i]=begin-scheduled[i];
                            times.put(begin,i);
                        }
                        var result=super.onBinary(ws,bytes,last);
                        if(last){
                            callback[i]=System.nanoTime()-begin;
                            allocated.add(bean.getCurrentThreadAllocatedBytes()-mem);
                            i+=lanes;
                            done.countDown();
                            if(replacing)cut.countDown();
                        }
                        return result;
                    }
                }
                var handler=new Handler(lane);
                map.put(NativeWire.digest((name+"/"+conn.dhanAttempt()).getBytes(StandardCharsets.UTF_8)),lane);
                clients.add(http.newWebSocketBuilder().buildAsync(java.net.URI.create("ws://127.0.0.1:"+socket.getLocalPort()),handler).join());
                if(replacing) {
                    var next=new ServerSocket(0,1,java.net.InetAddress.getByName("127.0.0.1"));
                    servers.add(pool.submit(()->{
                        try(next){serve(next,tape,n/2,1,start,scheduled,offered,done,closed);}
                        return null;
                    }));
                    // Maintain the original offer axis, including time spent waiting for the successor.
                    var second=NativeWire.digest((name+"/"+(conn.dhanAttempt()+1)).getBytes(StandardCharsets.UTF_8));
                    map.put(second,0);
                    var original=clients.getFirst();
                    var replacingClient=CompletableFuture.runAsync(()->{
                        try{
                            require(cut.await(90,TimeUnit.SECONDS),"first half");
                            long at=System.nanoTime();
                            var replacement=new Handler(n/2);
                            clients.add(http.newWebSocketBuilder().buildAsync(
                                    java.net.URI.create("ws://127.0.0.1:"+next.getLocalPort()),replacement).join());
                            original.abort();
                            handler.onBinary(original,ByteBuffer.wrap(tape[0]),true);
                            require(conn.getSocket()==clients.getLast(),"stale connection");
                            System.out.println("RECONNECT "+(at-start)+" "+(System.nanoTime()-start));
                        }catch(InterruptedException e){throw new AssertionError(e);}
                    });
                    servers.add(replacingClient);
                }
            }
            System.out.println("START "+(start+ManagementFactory.getRuntimeMXBean().getUptime()*1_000_000L-System.nanoTime()));
            long peakMemory=0,queryNanos=0,queries=0,peakAge=0,peakQueue=0,peakLag=0;
            var polls=sql.queryForMap("select wal_bytes wal from pg_stat_wal");
            long lastLagSample=0;
            long firstOffset=0;
            long compile=ManagementFactory.getCompilationMXBean().getTotalCompilationTime();
            long high=0,bytes=0,on=0,typed=0,ackAt=0;
            int[] seen={0};
            int[] orderByOffset=lanes==1?null:new int[n];
            int[] order=new int[1];
            long nextSample=start;
            long verified0=spool.verifiedReceipts(),retired0=spool.retiredFrames();
            long lastOffset=0,lastQuery=0,lastCheckpoint=0;
            var trace=new ArrayList<long[]>();
            var visible=new long[n];
            Arrays.fill(visible,Long.MAX_VALUE);
            var checkpoints=new ArrayList<String>();
            long opens=ManagementFactory.getClassLoadingMXBean().getTotalLoadedClassCount();
            long typedBase=sql.queryForObject("select count(*) from typed_market_observations",Long.class);
            while(true){
                long now=System.nanoTime();
                require(now<end+TimeUnit.SECONDS.toNanos(200),"drain timeout "+seen[0]+" pending "+spool.pending());
                long ack=spool.acknowledgements()-a0;
                if(now<end)ackAt=ack;
                long admitted=(long)(counter(registry,"admitted")-ok0);
                long refused=(long)(counter(registry,"refused")-no0);
                peakMemory=Math.max(peakMemory,(long)registry.get("native.shadow.memory.unconfirmed").gauge().value());
                high=Math.max(high,admitted-seen[0]);
                bytes=Math.max(bytes,spool.bytes());
                peakAge=Math.max(peakAge,spool.ageMillis());
                peakQueue=Math.max(peakQueue,spool.queued());
                if(now>=start && (lastLagSample==0 || now-lastLagSample>(firstOffset==0?25_000_000L:1_000_000_000L))){
                    long committed=offset(admin,cfg)-base;
                    lastOffset=committed;
                    if(committed>0 && firstOffset==0)firstOffset=System.nanoTime()-start;
                    peakLag=Math.max(peakLag,ack-committed);
                    lastLagSample=now;
                }
                if (now>=nextSample){
                    long elapsed=System.nanoTime()-start;
                    trace.add(new long[]{elapsed,n-done.getCount(),(long)(registry.counter("native.shadow.submitted").count()-submitted),
                        admitted,spool.verifiedReceipts()-verified0,spool.retiredFrames()-retired0,
                        commits.completed-base,seen[0],lastOffset,spool.queued(),spool.pending(),spool.ageMillis(),
                        OpenLoop.gc()-gc0,ManagementFactory.getCompilationMXBean().getTotalCompilationTime()-compile,
                        ManagementFactory.getClassLoadingMXBean().getTotalLoadedClassCount()-opens,lastQuery,
                        (long)(timer(registry,"ipc")-ipc),spool.flushNanos()-w0,spool.selectionNanos()-sel,
                        poolStats(sql),Runtime.getRuntime().totalMemory()-Runtime.getRuntime().freeMemory()});
                    nextSample=now+(elapsed<1_500_000_000L?1_000_000L:100_000_000L);
                    if(lastCheckpoint==0 || now-lastCheckpoint>5_000_000_000L){
                        var db=sql.queryForMap("select wal_bytes,checkpoints_timed,checkpoints_req,buffers_checkpoint from pg_stat_wal cross join pg_stat_bgwriter");
                        checkpoints.add(elapsed+","+String.join(",",db.values().stream().map(Object::toString).toList()));
                        lastCheckpoint=now;
                    }
                }
                int before=seen[0];
                long q=System.nanoTime();
                var rows=sql.query("""
                        select evidence#>>'{capture,connection}',(evidence#>>'{capture,monotonic}')::bigint,
                        evidence->>'raw',(evidence#>>'{capture,frame}')::bigint from native_market_evidence
                        where topic=? and partition_id=0 and kafka_offset>=? order by kafka_offset limit 1024
                        """,(r,index)->{
                    int lane=map.get(r.getString(1));
                    var matched=byLane.get(lane).floorEntry(r.getLong(2));
                    require(matched!=null,"unknown receipt");
                    int indexInTape=matched.getValue();
                    require(Arrays.equals(tape[indexInTape],Base64.getDecoder().decode(r.getString(3))),"substitution");
                    if(lastSeq[lane]>=indexInTape+1)order[0]++;
                    lastSeq[lane]=indexInTape+1;
                    return indexInTape;
                },cfg.topic(),base+before);
                now=System.nanoTime();
                lastQuery=now-q;
                queryNanos+=lastQuery;queries++;
                for(int i:rows){
                    require(sqlTime[i]==0,"duplicate SQL");
                    if(orderByOffset!=null) orderByOffset[seen[0]]=i;
                    sqlTime[i]=now-scheduled[i];
                    visible[i]=now;
                    if(now<end)on++;
                    typed+=tape[i][0]==6?2:1;
                    seen[0]++;
                }
                if(done.getCount()==0 && admitted+refused==n && ack==admitted && spool.pending()==0
                        && admitted==seen[0] && offset(admin,cfg)==base+admitted)break;
                Thread.sleep(5);
            }
            long finish=System.nanoTime();
            long elapsed=(finish-start)/1_000_000;
            for(var server:servers)server.get();
            for(var client:clients)client.abort();
            System.out.printf("PROOF %d %d %d %d %d%n", Arrays.stream(offered).filter(t->t>0).count(),
                    spool.verifiedReceipts()-verified0,spool.retiredFrames()-retired0,commits.completed-base,
                    System.nanoTime()-end);
            System.out.println("CLOCK "+serial+" "+start+" "+finish);
            if(orderByOffset!=null)try(var perm=Files.newBufferedWriter(file("permutation"))){
                for(int i=0;i<n;i++)if(orderByOffset[i]!=i)perm.write(i+","+orderByOffset[i]+"\n");
            }
            long physical=RecoveryProof.physical(admin,cfg)-base;
            require(physical==n,"unexpected physical log end");
            System.out.println("PHYSICAL "+serial+" "+physical);
            long typedRows=sql.queryForObject("select count(*) from typed_market_observations",Long.class)-typedBase;
            require(typed==typedRows,"typed cardinality");
            long missing=sql.queryForObject("""
                    select count(*) from native_market_evidence n
                    where kafka_offset>=? and (not exists (select 1 from typed_market_observations t
                        where t.delivery_id=n.delivery_id and t.known_seconds=n.known_seconds
                          and t.known_nanos=n.known_nanos and t.scope->>'role'='SHADOW'
                          and t.scope->>'canonical'=n.evidence->>'canonical'
                          and t.scope->>'master'=n.evidence#>>'{capture,master}'
                          and t.scope->>'generation'=n.evidence#>>'{capture,generation}'
                          and t.scope->'session'=to_jsonb(string_to_array(n.evidence#>>'{capture,session}','-')::int[])
                          and t.scope->>'provider'=n.evidence#>>'{capture,provider}'
                          and (t.evidence#>>'{clocks,receipt}')::numeric =
                            (n.evidence#>>'{capture,receipt_seconds}')::numeric +
                            (n.evidence#>>'{capture,receipt_nanos}')::numeric/1000000000
                          and (t.evidence#>>'{clocks,knownAt}')::numeric =
                            n.known_seconds::numeric+n.known_nanos::numeric/1000000000)
                    or (n.evidence->>'kind'='REFERENCE' and not exists
                        (select 1 from typed_market_observations t
                         where t.delivery_id=left(n.delivery_id,-1)||'1'
                           and t.known_seconds=n.known_seconds and t.known_nanos=n.known_nanos
                           and t.scope->>'canonical'=n.evidence->>'canonical')))
                    """,Long.class,base);
            System.out.println("AUDIT "+serial+" "+missing+" "+sql.queryForObject(
                    "select jsonb_typeof(scope->'session') from typed_market_observations limit 1",String.class));
            require(Arrays.stream(offered).allMatch(v->v>0),"unsent offer");
            var sizes=sql.queryForMap("select pg_total_relation_size('native_market_evidence') nb,pg_total_relation_size('typed_market_observations') tb");
            System.out.printf("STORE %s %s %d %d%n",sizes.get("nb"),sizes.get("tb"),
                    Runtime.getRuntime().totalMemory()-Runtime.getRuntime().freeMemory(),spool.attempts());
            long used=ProcessHandle.current().info().totalCpuDuration().orElseThrow().toMillis()-cpu;
            long deadline=Arrays.stream(sqlTime).filter(x->x>250_000_000L).count();
            long submissions=(long)(registry.counter("native.shadow.submitted").count()-submitted);
            long ingress=(long)(registry.counter("native.shadow.frames").count()-frames);
            long admissions=(long)(counter(registry,"admitted")-ok0);
            long refusals=(long)(counter(registry,"refused")-no0);
            System.out.printf("INGRESS %d %d %d %d %d %s%n",ingress,submissions,admissions,refusals,peakMemory,gap(spool));
            require(ingress==n && admissions==seen[0] && admissions+refusals==n,"unreconciled");
            System.out.printf(Locale.ROOT,"LOAD %s %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %.0f %.0f %.0f %d %d %d%n",
                    mode,lanes,rate,n,n-done.getCount(),admissions,refusals,spool.acknowledgements()-a0,seen[0],typedRows,
                    offset(admin,cfg)-base,on,deadline,elapsed,high,bytes,order[0],spool.quarantineCount(),spool.flushes()-f0,
                    (spool.flushNanos()-w0)/1000,used,allocated.sum()/n,OpenLoop.gc()-gc0,timer(registry,"admission")-m0,
                    timer(registry,"reconciliation")-p0,timer(registry,"sql.commit")-s0,ackAt,dropped.get(),spool.pending());
            System.out.printf(Locale.ROOT,"STAGES %.0f %.0f%n",timer(registry,"ipc")-ipc,
                    timer(registry,"native.request")-nativeTime);
            System.out.printf("LOCAL %d %d %d %d%n",(spool.selectionNanos()-sel)/1000,
                    (spool.validationNanos()-val)/1000,(spool.retirementNanos()-ret)/1000,spool.reads()-reads);
            int[] lag;
            long[] relative=new long[n],observed=new long[n];
            for(int i=0;i<n;i++){
                relative[i]=scheduled[i]-start;
                observed[i]=visible[i]==Long.MAX_VALUE?Long.MAX_VALUE:visible[i]-start;
            }
            lag=Cutoff.lag(relative,observed,seconds);
            System.out.println("LAG "+Arrays.toString(lag).replace(" ",""));
            System.out.println("GROW "+Cutoff.growth(lag).orElse(Double.NaN));
            try(var out=Files.newBufferedWriter(file("ranges"))){
                for(int i=0;i<n;){
                    int j=i+1;
                    while(j<n && observed[j]==observed[i])j++;
                    out.write(i+","+j+","+observed[i]+"\n");
                    i=j;
                }
            }
            try(var out=Files.newBufferedWriter(file("types"))){
                int[] visits=new int[instruments+1];
                for(int i=0;i<n;i++){
                    int k=instrument(tape[i]);
                    if(visits[k]++<16 || i<144)out.write(i+","+k+","+tape[i][0]+"\n");
                }
            }
            try(var out=Files.newBufferedWriter(file("transactions"))){
                long[] t;
                while((t=commits.transactions.poll())!=null)
                    out.write((t[0]-base)+","+t[1]+","+(t[2]-start)+","+(t[3]-start)+"\n");
            }
            try(var out=Files.newBufferedWriter(file("samples"))){
                for(var row:trace)out.write(Arrays.toString(row).replace("[","").replace("]","").replace(" ","")+"\n");
            }
            Files.write(file("checkpoints"),checkpoints);
            try(var out=Files.newBufferedWriter(file("early"))){
                for(int i=0;i<Math.min(1024,n);i++)
                    out.write(i+","+relative[i]+","+offered[i]+","+arrived[i]+","+callback[i]+","+sqlTime[i]+"\n");
            }
            var stats=sql.queryForMap("select wal_bytes wal from pg_stat_wal");
            System.out.printf("COST %d %d %d %d %d %d %d %d %d%n",queries,queryNanos/1000,peakAge,peakQueue,peakLag,
                    firstOffset/1000,ManagementFactory.getCompilationMXBean().getTotalCompilationTime()-compile,
                    ((Number)stats.get("wal")).longValue()-((Number)polls.get("wal")).longValue(),sqlTime[0]/1000);
            try{
                var detail=spool.getClass().getMethod("profile").invoke(spool);
                System.out.println("DETAIL "+detail);
            }catch(NoSuchMethodException baseline){}
            int[] counts=new int[instruments+1];
            for(var raw:tape)counts[instrument(raw)]++;
            long[][] samples=new long[instruments+1][];
            for(int k=1;k<=instruments;k++)samples[k]=new long[counts[k]];
            int[] fill=new int[instruments+1];
            try(var output=Files.newBufferedWriter(Path.of(System.getProperty("out")+"-"+serial+".csv"))){
                output.write("index,scope,scheduledNs,offerSkewNs,arrivalSkewNs,sqlNs\n");
                for(int i=0;i<n;i++){
                    int k=instrument(tape[i]);
                    if(sqlTime[i]>0)samples[k][fill[k]++]=sqlTime[i];
                    if(sqlTime[i]>250000000L)output.write(i+","+k+","+(scheduled[i]-start)+","+offered[i]+","+arrived[i]+","+sqlTime[i]+"\n");
                }
            }
            for(int k=1;k<=instruments;k++)if(counts[k]>0){
                int count=fill[k];
                var a=samples[k];Arrays.sort(a,0,count);
                System.out.printf("SCOPE %d %d %d %d %d %d%n",k,counts[k],count,count==0?-1:a[(int)Math.ceil(count*.95)-1]/1000,
                        count==0?-1:a[(int)Math.ceil(count*.99)-1]/1000,count==0?-1:a[count-1]/1000);
            }
            percent("offer",offered);percent("receive",arrived);percent("callback",callback);percent("sql",sqlTime);
            require(missing==0,"typed identity");
            System.out.printf("ENDSTATE %d %d %d %d %d %d %d%n",spool.pending(),spool.queued(),
                    spool.quarantineCount(),spool.acknowledgements()-a0,spool.admissionWaits(),order[0],typedRows);
            require(ingress==n && submissions==n && admissions==n && refusals==0 && order[0]==0
                    && spool.verifiedReceipts()-verified0==n && spool.retiredFrames()-retired0==n
                    && commits.completed-base==n && spool.pending()==0 && spool.quarantineCount()==0
                    && spool.acknowledgements()-a0==n && spool.queued()==0 && offset(admin,cfg)-base==n,"custody");
            GoldRun.export(sql,cfg);
        }
    }

    public static void main(String[] args)throws Exception {
        long boot=System.nanoTime();
        System.out.println("PROCESS "+ManagementFactory.getRuntimeMXBean().getUptime());
        int instruments=Integer.parseInt(args[0]);
        var bindings=new ArrayList<NativeSettings.Binding>();
        var entries=new ArrayList<ControlMessage.MappingEntry>();
        for(int i=1;i<=instruments;i++){
            var id=new UUID(1,i);
            bindings.add(new NativeSettings.Binding("DHAN",i,2,id,"X","S",0));
            entries.add(new ControlMessage.MappingEntry("dhan",8589934592L+i,id.toString()));
        }
        boolean golden=args[1].equals("golden");
        if(golden) {
            var key=new UUID(1,257);
            bindings.add(new NativeSettings.Binding("KITE",257,null,key,"X","S",2));
            entries.add(new ControlMessage.MappingEntry("kite",257,key.toString()));
        }
        var dir=Files.createTempDirectory("bounded-offline-");
        var cfg=new NativeSettings(dir,"offline-native","offline-group",new UUID(2,3),1,bindings,
                1024,4096,8192,33554432,67108864,64,20000,2,250,1000,4000);
        if(Boolean.getBoolean("grouped"))
            cfg=(NativeSettings)NativeSettings.class.getMethod("grouped",int.class,int.class,int.class)
                    .invoke(cfg,Integer.getInteger("records",8),Integer.getInteger("waitMicros",1200),Integer.getInteger("capacity",128));
        if(Boolean.getBoolean("defer"))
            cfg=new NativeSettings(dir,cfg.topic(),cfg.group(),cfg.master(),1,bindings,
                    1024,4096,8192,33554432,67108864,64,20000,2,250,1000,4000,
                    new NativeSettings.Flush(cfg.flush().records(),cfg.flush().waitMicros(),cfg.flush().queue(),true));
        System.out.println("CONFIG "+(System.nanoTime()-boot));
        var properties=mock(com.marketdata.config.application.ApplicationProperties.class);
        when(properties.provider()).thenReturn(mock(com.marketdata.config.application.ApplicationProperties.Provider.class));
        var broker=new EmbeddedKafkaKraftBroker(1,1,cfg.topic());
        broker.afterPropertiesSet();
        long kafka=System.nanoTime();
        var database=EmbeddedPostgres.builder();
        if(Boolean.getBoolean("syncDb"))
            database.setServerConfig("fsync","on").setServerConfig("synchronous_commit","on")
                    .setServerConfig("full_page_writes","on");
        try(var pg=database.start();var coordination=Executors.newSingleThreadScheduledExecutor();var pool=new PathProfile.MeasuredPool();
            var admin=Admin.create(Map.of("bootstrap.servers",broker.getBrokersAsString()));
            var writers=new ThreadPoolExecutor(12,12,0,TimeUnit.SECONDS,new ArrayBlockingQueue<>(8192))){
            pool.setDataSource(pg.getPostgresDatabase());
            var jdbc=new JdbcTemplate(pool);
            for(String m:List.of("V51__typed_market_observations","V53__native_market_evidence","V45__live_gateway_ownership","V54__gateway_generation","V55__quote_authority"))
                jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/"+m+".sql")));
            long postgres=System.nanoTime();
            System.out.println("DB "+jdbc.queryForMap("select current_setting('fsync') sync,current_setting('synchronous_commit') commit_mode,current_setting('checkpoint_timeout') checkpoint,current_setting('shared_buffers') buffers"));
            var databaseState=jdbc.queryForMap("""
                select current_setting('server_version') as version,current_setting('fsync') as fsync,
                  current_setting('synchronous_commit') as sync,current_setting('full_page_writes') as fpw,
                  current_setting('max_wal_size') as maxwal,current_setting('wal_level') as wal,
                  current_setting('transaction_isolation') as isolation,current_setting('checkpoint_timeout') as checkpoint,
                  current_setting('shared_buffers') as buffers
                """);
            if(Boolean.getBoolean("syncDb"))for(String key:List.of("fsync","sync","fpw"))
                require("on".equals(databaseState.get(key)),"Unqualified database setting "+key);
            var description=admin.describeTopics(List.of(cfg.topic())).allTopicNames().get(20,TimeUnit.SECONDS).get(cfg.topic());
            require(description.partitions().size()==1 && description.partitions().getFirst().replicas().size()==1,
                    "Unexpected broker topology");
            System.out.println("EFFECTIVE "+String.join("|",databaseState.values().stream().map(Object::toString).toList())
                    +"|"+pool.getMaximumPoolSize()+"|"+pool.getConnectionTimeout());
            var owner=new LiveGatewayOwnership(jdbc,LiveGatewayOwnership.Role.GATEWAY,properties,true,null);
            long claim=System.nanoTime();
            owner.initialize();
            System.out.println("CLAIM "+owner.generation()+" "+(System.nanoTime()-claim));
            coordination.scheduleWithFixedDelay(()->{
                long t=System.nanoTime();
                owner.checkRegistration();
                System.out.println("OBSERVE "+owner.generation()+" "+(System.nanoTime()-t)+" "+owner.acceptsLiveWork());
            },0,5,TimeUnit.SECONDS);
            int port;
            try(var socket=new ServerSocket(0)){port=socket.getLocalPort();}
            var props=new RustSidecarProperties(true,Path.of("rust/target/release/rust-sidecar").toAbsolutePath().toString(),
                    "127.0.0.1",port,broker.getBrokersAsString(),"unused",Duration.ofSeconds(20),Duration.ofSeconds(25),0,null,null);
            var manager=new RustSidecarLifecycleManager(props,e->{});
            var metrics=new SimpleMeterRegistry();
            var inbox=new NativeInbox(jdbc,new ObservationJournal(jdbc,new ObjectMapper().findAndRegisterModules()),cfg,Clock.systemUTC(),owner);
            var listener=new NativeConfiguration().nativeListener(cfg,props,inbox,metrics);
            instrument(listener.getContainerProperties());
            AtomicInteger seals=new AtomicInteger();
            try(var spool=new NativeSpool(cfg,()->{
                if(args[1].startsWith("stall/")) {
                    int group=seals.incrementAndGet();
                    int ms=group==6?800:group==140?1500:0;
                    if(ms>0) {
                        long since=System.nanoTime();
                        try {TimeUnit.MILLISECONDS.sleep(ms);}
                        catch(InterruptedException ex){Thread.currentThread().interrupt();throw new IllegalStateException(ex);}
                        System.out.println("HOLD "+group+" "+ms+" "+(System.nanoTime()-since));
                    }
                }
                owner.checkBatch();
            })){
                long disk=System.nanoTime();
                manager.configureShadow(cfg);
                manager.start();
                for(int i=0;i<300 && manager.currentState()!=RustSidecarLifecycleManager.State.HEALTHY;i++)Thread.sleep(50);
                long healthy=System.nanoTime();
                manager.pushMappingSnapshot(1,entries);
                manager.markMappingSynced();
                long sync=System.nanoTime();
                listener.start();
                if(golden) {
                    org.awaitility.Awaitility.await().atMost(20,TimeUnit.SECONDS).until(
                            ()->listener.getAssignedPartitions()!=null && !listener.getAssignedPartitions().isEmpty());
                    serial++;
                    GoldRun.run(cfg,spool,jdbc,manager,admin);
                    return;
                }
                try(var relay=new NativeRelay(cfg,spool,manager,owner,metrics);
                    var bridge=new RustFrameForwardingBridge(Optional.of(manager),
                            new MarketDataIngestionServiceImpl(mock(IngestionRingBuffer.class),mock(IngestionMetricsRecorder.class),owner),
                            mock(RawFrameDiskSpooler.class),Optional.of(relay))){
                    for(int j=0;j<150 && (listener.getAssignedPartitions()==null || listener.getAssignedPartitions().isEmpty());j++)
                        Thread.sleep(100);
                    require(listener.getAssignedPartitions()!=null && !listener.getAssignedPartitions().isEmpty(),"unassigned");
                    System.out.printf("BOOT %d %d %d %d %d %d%n",(kafka-boot)/1000000,(postgres-kafka)/1000000,
                            (disk-postgres)/1000000,(healthy-disk)/1000000,(sync-healthy)/1000000,(System.nanoTime()-sync)/1000000);
                    long base=0;
                    for(String spec:Arrays.copyOfRange(args,1,args.length)){
                        var v=spec.split("/");
                        int rate=Integer.parseInt(v[1]),seconds=Integer.parseInt(v[2]);
                        run(rate,seconds,v[0],instruments,cfg,relay,spool,jdbc,admin,base,bridge,metrics,Integer.parseInt(v[3]));
                        base=offset(admin,cfg);
                        owner.checkBatch();
                        require(owner.acceptsLiveWork(),"lost registration");
                    }
                }
            } finally {listener.stop();manager.stop();}
        } finally {broker.destroy();}
    }
}
