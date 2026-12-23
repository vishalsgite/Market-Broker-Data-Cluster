package com.marketdata.rustsidecar.nativefeed;

import java.nio.file.*;
import java.nio.channels.FileChannel;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.LockSupport;
import static java.nio.file.StandardOpenOption.*;
import static com.marketdata.rustsidecar.nativefeed.RecoveryProof.*;

/** Freshly forced groups. A second platform thread reproduces the replay handoff. */
public final class OpenCost {
    static long[] read(Path path,int size,String expected)throws Exception{
        var b=ByteBuffer.allocate(size);
        long start=System.nanoTime(),open,body;
        try(var in=FileChannel.open(path,READ,LinkOption.NOFOLLOW_LINKS)){
            open=System.nanoTime();
            require(in.size()==size);
            while(b.hasRemaining())require(in.read(b)>0);
            require(in.size()==size);
            body=System.nanoTime();
        }
        long end=System.nanoTime();
        require(b.getInt(0)==size-68);
        require(expected.equals(NativeWire.digest(Arrays.copyOfRange(b.array(),68,size))));
        return new long[]{open-start,body-open,end-body};
    }
    public static void main(String[] args)throws Exception{
        Path dir=Files.createTempDirectory("bounded-offline-");
        var cfg=config(dir,false);
        var cases=new ArrayList<>(List.of("inline","worker","verify","delay1","delay4","delay8","delay16"));
        var random=new Random(7);
        try(var bg=Executors.newSingleThreadExecutor()){
            int i=2;
            for(int j=0;j<Integer.parseInt(args[0]);j++){
                Collections.shuffle(cases,random);
                for(String mode:cases){
                    var key="capture-"+new UUID(5,6)+"-"+String.format("%019d",i)+".group.ready";
                    var path=dir.resolve(key);
                    var tmp=dir.resolve(key+"."+UUID.randomUUID()+".writing");
                    var frames=new ArrayList<NativeWire.Frame>();
                    for(int k=0;k<32;k++)frames.add(capture(cfg,i++));
                    byte[] bytes=JSON.writeValueAsBytes(Map.of("version",1,"frames",frames));
                    int size=bytes.length+68;
                    var digest=NativeWire.digest(bytes);
                    var b=ByteBuffer.allocate(size).putInt(bytes.length).put(digest.getBytes(StandardCharsets.US_ASCII)).put(bytes).flip();
                    require(Files.getFileStore(dir).getUsableSpace()>size);
                    try(var out=FileChannel.open(tmp,CREATE_NEW,WRITE)){
                        while(b.hasRemaining())out.write(b);
                        out.force(true);
                    }
                    Files.move(tmp,path,StandardCopyOption.ATOMIC_MOVE);
                    long moved=System.nanoTime();
                    if(mode.equals("verify"))read(path,size,digest);
                    int delay=mode.startsWith("delay")?Integer.parseInt(mode.substring(5)):0;
                    var job=(Callable<long[]>)()->{
                        if(delay>0)LockSupport.parkNanos(delay*1000000L);
                        long start=System.nanoTime();
                        var parts=read(path,size,digest);
                        long finish=System.nanoTime();
                        return new long[]{start-moved,parts[0],parts[1],parts[2],finish-moved};
                    };
                    var v=mode.equals("inline")?job.call():bg.submit(job).get(10,TimeUnit.SECONDS);
                    System.out.printf("OPEN %d %s %d %d %d %d %d%n",j,mode,v[0],v[1],v[2],v[3],v[4]);
                    Files.delete(path);
                }
            }
        }
        Files.delete(dir);
    }
}
