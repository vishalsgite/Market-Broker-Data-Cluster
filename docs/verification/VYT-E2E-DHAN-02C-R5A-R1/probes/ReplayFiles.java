package com.marketdata.rustsidecar.nativefeed;

import com.marketdata.observation.Delivery;
import java.nio.file.*;
import java.nio.channels.FileChannel;
import java.util.concurrent.*;
import java.time.Instant;
import java.util.*;
import static java.nio.file.StandardOpenOption.*;
import static com.marketdata.rustsidecar.nativefeed.RecoveryProof.require;

public final class ReplayFiles {
    public static void main(String[] args)throws Exception{
        var dir=Files.createTempDirectory("bounded-offline-");
        var bindings=new ArrayList<NativeSettings.Binding>();
        for(int i=1;i<=48;i++)bindings.add(new NativeSettings.Binding("DHAN",i,2,new UUID(1,i),"X","S",0));
        var cfg=new NativeSettings(dir,"offline-native","offline-group",new UUID(2,3),1,bindings,
                1024,4096,8192,33554432,67108864,64,20000,2,250,1000,4000,
                new NativeSettings.Flush(32,22000,512,true));
        var tape=new TransitionTape(48,1030,false);
        var read=NativeSpool.class.getDeclaredMethod("read",String.class);
        read.setAccessible(true);
        var random=new Random(73);
        var modes=new ArrayList<>(List.of("immediate","verified","reopen"));
        try(var spool=new NativeSpool(cfg);var reader=Executors.newSingleThreadExecutor()){
            int issued=0;
            for(int j=0;j<80;j++){
                Collections.shuffle(modes,random);
                for(String mode:modes){
                    var frames=new ArrayList<NativeWire.Frame>();
                    for(int i=0;i<32;i++)frames.add(NativeWire.Frame.of(cfg,"dhan","synthetic-0/1",
                            tape.next(issued++),Delivery.accept(),Instant.now(),System.nanoTime()));
                    var base=frames.getFirst().capture();
                    String key="capture-"+base.generation()+"-"+String.format("%019d",base.frame())+".group.ready";
                    long t=System.nanoTime();
                    spool.seal(frames);
                    long sealed=System.nanoTime();
                    if(mode.equals("verified"))read.invoke(spool,key);
                    if(mode.equals("reopen"))try(var handle=FileChannel.open(dir.resolve(key),READ,LinkOption.NOFOLLOW_LINKS)){
                        require(handle.size()>68);
                    }
                    long ready=System.nanoTime();
                    var values=reader.submit(()->{
                        long before=System.nanoTime();
                        long io=Long.parseLong(spool.profile().split(" ")[1]);
                        read.invoke(spool,key);
                        long diff=Long.parseLong(spool.profile().split(" ")[1])-io;
                        return new long[]{before,diff,System.nanoTime()};
                    }).get(20,TimeUnit.SECONDS);
                    System.out.printf("READER %d %s %d %d %d %d %d %d%n",j,mode,sealed-t,ready-sealed,
                            values[0]-ready,values[1],values[2]-values[0],values[2]-sealed);
                }
            }
            require(spool.pending()==issued);
        }
    }
}
