package com.marketdata.rustsidecar.nativefeed;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.observation.Delivery;
import com.marketdata.rustsidecar.protocol.SidecarMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.io.IOException;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

import static com.marketdata.rustsidecar.nativefeed.NativeWire.*;
import static org.junit.jupiter.api.Assertions.*;

public class OwnershipReviewTest {
    @TempDir Path dir;
    static final UUID CANON=new UUID(1,2);
    static NativeSettings cfg(Path p){
        return new NativeSettings(p,"isolated","reader",new UUID(2,3),1,
                List.of(new NativeSettings.Binding("DHAN",1,2,CANON,"X","S",0)),
                1024,4096,32,131072,0,4,2000,10,100,400,3000,
                new NativeSettings.Flush(2,5000,8,true));
    }
    static Frame input(NativeSettings s,int i){
        return Frame.of(s,"dhan","fixture",new byte[]{5,12,0,2,1,0,0,0,(byte)i,0,0,0},
                new Delivery.Capture(new UUID(3,4),i),Instant.ofEpochSecond(1750000000),i);
    }
    static SidecarMessage.Observed ack(Frame f){
        var p=new Packet(3,f.capture(),0,f.capture().id(0,0).key(),1,2,CANON,"OI_ONLY",5,12,f.payload(),
                new ObjectMapper().createObjectNode().put("OI",f.capture().frame()),"OBSERVED");
        return new SidecarMessage.Observed("test",List.of(new SidecarMessage.Outcome(p,"ACKNOWLEDGED")),1,2);
    }
    static long ready(Path p)throws IOException{
        try(var files=Files.list(p)){return files.filter(x->x.toString().endsWith(".ready")).count();}
    }
    static void child(Path p,String mode)throws Exception {
        var s=cfg(p);
        if(mode.equals("race")){
            System.out.println("READY");
            if(System.in.read()!=1)throw new AssertionError();
        }
        NativeSpool d;
        try {d=new NativeSpool(s);}
        catch(IOException e){
            if(!"Native spool already owned".equals(e.getMessage()))throw e;
            System.out.println("EXCLUDED");
            return;
        }
        if(mode.equals("race")){
            System.out.println("ACQUIRED");
            if(System.in.read()!=2)throw new AssertionError();
        }
        if(mode.equals("write")){
            System.out.println("OWNED");
            if(System.in.read()!=1)throw new AssertionError();
            assertTrue(d.admit(input(s,2)));
        }
        if(mode.equals("memory"))synchronized(d){
            var a=d.defer(input(s,2)).toCompletableFuture();
            var b=d.defer(input(s,3)).toCompletableFuture();
            System.out.println("CRASH gap="+d.coverageGap()+" completed="+a.isDone()+","+b.isDone()+" pending="+d.pending());
            System.out.flush();
            Runtime.getRuntime().halt(19);
        }
        System.out.println("WRITER available="+d.writerAvailable()+" pending="+d.pending()+" ready="+ready(p)+" gap="+d.coverageGap());
        d.close();
    }
    static Process launch(Path p,String mode)throws IOException{
        return new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-cp",System.getProperty("java.class.path"),OwnershipReviewTest.class.getName(),p.toString(),mode)
                .redirectError(ProcessBuilder.Redirect.INHERIT).start();
    }
    static String challenge(Path p,String mode,NativeSpool a)throws Exception{
        var proc=launch(p,mode);
        try {
            if(mode.equals("write")){
                String result=CompletableFuture.supplyAsync(()->{
                    try{return proc.inputReader().readLine();}catch(IOException e){throw new CompletionException(e);}
                }).get(30,TimeUnit.SECONDS);
                assertTrue(a.admit(input(cfg(p),1)));
                if("OWNED".equals(result)){proc.getOutputStream().write(1);proc.getOutputStream().flush();}
                else {assertEquals("EXCLUDED",result);return result;}
            }
            assertTrue(proc.waitFor(30,TimeUnit.SECONDS));
            assertTrue(proc.exitValue()==0 || proc.exitValue()==19);
            return proc.inputReader().lines().findFirst().orElseThrow();
        } finally {if(proc.isAlive()) proc.destroyForcibly().waitFor();}
    }
    static boolean run(Path path,String mode,int round)throws Exception{
        Files.createDirectories(path.resolve("alias"));
        var s=cfg(path);
        var a=new NativeSpool(s);
        var barrier=new CountDownLatch(1);
        var done=new CountDownLatch(1);
        var pool=Executors.newSingleThreadExecutor();
        Future<Boolean> sender=null;
        String before,after;int pending;long files;
        try {
            if(mode.equals("delay")){
                assertTrue(a.admit(input(s,1)));
                sender=pool.submit(()->a.step(f->{barrier.countDown();done.await(90,TimeUnit.SECONDS);return ack(f);}));
                assertTrue(barrier.await(10,TimeUnit.SECONDS));
                assertThrows(IOException.class,a::close);
            }
            before=challenge(path,"check",a);
            assertEquals("EXCLUDED",before);
            for(int i=0;i<10;i++){
                var alias=i%2==0?path:path.resolve("alias/..");
                assertThrows(OverlappingFileLockException.class,()->new NativeSpool(cfg(alias)));
            }
            after=challenge(path,mode,a);
            pending=a.pending();files=ready(path);
            System.out.printf("OWNER %s %d first=%s duplicate=overlap active=%s second=%s parentPending=%d ready=%d marker=%s%n",
                    mode,round,before,a.writerAvailable(),after,pending,files,Files.exists(path.resolve("coverage.open")));
        } finally{
            done.countDown();
            if(sender!=null)assertTrue(sender.get(10,TimeUnit.SECONDS));
            pool.shutdownNow();
            a.close();
        }
        try(var successor=new NativeSpool(s)){
            System.out.printf("NEXT %s %d writer=%s gap=%s pending=%d ready=%d%n",mode,round,successor.writerAvailable(),
                    successor.coverageGap(),successor.pending(),ready(path));
            return after.equals("EXCLUDED") && successor.pending()==(mode.equals("write")?1:0);
        }
    }
    @Test void crossProcessAfterRejectedDuplicate()throws Exception{assertTrue(run(dir,"write",0));}
    @Test void timedOutReplayKeepsLock()throws Exception{assertTrue(run(dir,"delay",0));}
    @Test void cannotClearAnotherProcessGap()throws Exception{assertTrue(run(dir,"memory",0));}

    @ParameterizedTest @ValueSource(ints={1,2,3})
    void retirementFailure(int at)throws Exception{retire(dir,at,3,true);}
    static void retire(Path p,int at,int total,boolean strict)throws Exception{
        var s=cfg(p);
        try(var disk=new NativeSpool(s)){
            for(int i=1;i<=total;i++)assertTrue(disk.admit(input(s,i)));
            Path victim;
            try(var paths=Files.list(p)){victim=paths.filter(x->x.toString().endsWith(".ready")).sorted().toList().get(at-1);}
            var held=p.resolve("held");
            assertThrows(IOException.class,()->disk.stepGroup(list->{
                Files.move(victim,held);
                return list.stream().map(OwnershipReviewTest::ack).toList();
            }));
            Files.move(held,victim);
            System.out.printf("PARTIAL at=%d reported=%d actual=%d ack=%d bytes=%d%n",
                    at,disk.pending(),ready(p),disk.acknowledgements(),disk.bytes());
            if(strict){
                assertEquals(total-at+1,disk.pending());
                assertEquals(at-1,disk.acknowledgements());
                assertEquals(ready(p),disk.pending());
                try(var paths=Files.list(p)){
                    long bytes=0;
                    for(Path x:paths.filter(x->x.toString().endsWith(".ready")).toList())bytes+=Files.size(x);
                    assertEquals(bytes,disk.bytes());
                }
            }
            assertEquals(total-at+1,disk.stepGroup(list->{
                assertEquals(at,list.getFirst().capture().frame());
                return list.stream().map(OwnershipReviewTest::ack).toList();
            }));
            System.out.printf("RETRY from=%d pending=%d ack=%d%n",at,disk.pending(),disk.acknowledgements());
            if(strict)assertEquals(total,disk.acknowledgements());
        }
    }
    @Test void foreignMarkerSurvivesCleanClose()throws Exception{
        var marker=dir.resolve("coverage.open");
        try(var a=new NativeSpool(cfg(dir))){Files.writeString(marker,"foreign");}
        assertTrue(Files.exists(marker));
        try(var b=new NativeSpool(cfg(dir))){assertTrue(b.coverageGap());}
    }
    private static String line(Process child)throws Exception {
        return CompletableFuture.supplyAsync(()->{
            try { return child.inputReader().readLine(); }
            catch(IOException e){throw new CompletionException(e);}
        }).get(30,TimeUnit.SECONDS);
    }
    static void simultaneous(Path p,int generation)throws Exception {
        var children=new ArrayList<Process>();
        try{
            for(int i=0;i<2;i++)children.add(launch(p,"race"));
            for(var c:children)assertEquals("READY",line(c));
            for(var c:children){ c.getOutputStream().write(1); c.getOutputStream().flush(); }
            var outcomes=List.of(line(children.getFirst()),line(children.getLast()));
            assertEquals(1,Collections.frequency(outcomes,"ACQUIRED"));
            assertEquals(1,Collections.frequency(outcomes,"EXCLUDED"));
            var owner=children.get(outcomes.indexOf("ACQUIRED"));
            owner.getOutputStream().write(2);
            owner.getOutputStream().flush();
            String state=line(owner);
            // If another process created the lock before losing tryLock,
            // an empty witness is conservatively treated as unresolved.
            assertTrue(state.startsWith("WRITER available=true pending=0 ready=0 gap="));
            for(var c:children){
                assertTrue(c.waitFor(15,TimeUnit.SECONDS));
                assertEquals(0,c.exitValue());
            }
            try(var next=new NativeSpool(cfg(p))){
                assertEquals(state.endsWith("gap=true"),next.coverageGap());
                System.out.println("RACE "+generation+" "+outcomes+" "+state+" successor="+next.writerAvailable());
            }
        } finally{ for(var c:children)if(c.isAlive())c.destroyForcibly().waitFor(); }
    }
    @Test void simultaneousJvmStartup()throws Exception { simultaneous(dir,1); }

    public static void main(String[] args)throws Exception{
        if(args.length==2){child(Path.of(args[0]),args[1]);return;}
        System.out.println("PLATFORM "+System.getProperty("os.name")+" "+System.getProperty("java.version"));
        boolean ok=true;
        for(int i=1;i<=3;i++)for(String mode:List.of("write","memory","delay"))
            ok &= run(Files.createTempDirectory("owner"),mode,i);
        var p=Files.createTempDirectory("foreign");
        try(var a=new NativeSpool(cfg(p))){Files.writeString(p.resolve("coverage.open"),"foreign");}
        System.out.println("FOREIGN retained="+Files.exists(p.resolve("coverage.open")));
        retire(Files.createTempDirectory("retire"),2,2,args.length==0);
        if(args.length==0){
            assertTrue(ok);
            var shared=Files.createTempDirectory("simultaneous");
            for(int i=1;i<=3;i++)simultaneous(shared,i);
        }
    }
}
