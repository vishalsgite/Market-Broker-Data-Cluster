package com.marketdata.rustsidecar.nativefeed;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.List;
import java.util.concurrent.*;
import static java.nio.file.StandardOpenOption.*;
import static org.mockito.Mockito.*;
import static com.marketdata.rustsidecar.nativefeed.RecoveryProof.*;

/** Test-only channel adapter exposes a partial real write to the parent before force. */
public class PartialWrite {
    static void write(Path dir)throws Exception {
        var s=config(dir,false);
        try(var spool=new NativeSpool(s);var channels=mockStatic(FileChannel.class)){
            var adapter=mock(FileChannel.class);
            channels.when(()->FileChannel.open(any(Path.class),eq(CREATE_NEW),eq(WRITE))).thenAnswer(open->{
                Path tmp=open.getArgument(0);
                var out=Files.newOutputStream(tmp,CREATE_NEW,WRITE);
                when(adapter.write(any(ByteBuffer.class))).thenAnswer(write->{
                    ByteBuffer input=write.getArgument(0);
                    byte[] prefix=new byte[input.remaining()/2];
                    input.get(prefix);
                    out.write(prefix);
                    out.flush();
                    Files.writeString(dir.resolve("barrier"),Integer.toString(prefix.length),CREATE_NEW);
                    new CountDownLatch(1).await();
                    return prefix.length;
                });
                return adapter;
            });
            spool.seal(List.of(capture(s,2),capture(s,3)));
        }
    }
    public static void main(String[] args)throws Exception {
        if(args.length==2){write(Path.of(args[1]));return;}
        var dir=Files.createTempDirectory("partial-evidence");
        var child=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "@"+args[0],PartialWrite.class.getName(),"write",dir.toString()).inheritIO().start();
        byte[] before;
        Path tmp;
        try{
            var signal=dir.resolve("barrier");
            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(30))
                    .until(()->!child.isAlive() || Files.exists(signal) && Files.size(signal)>0);
            require(child.isAlive());
            try(var files=Files.newDirectoryStream(dir,"*.writing")){tmp=files.iterator().next();}
            before=Files.readAllBytes(tmp);
            require(before.length==Integer.parseInt(Files.readString(signal)) && before.length>68);
            require(ByteBuffer.wrap(before).getInt()+68>before.length);
        }finally{require(child.destroyForcibly().waitFor(10,TimeUnit.SECONDS));}
        var s=config(dir,false);
        try(var spool=reopen(s)){
            require(spool.pending()==0 && spool.coverageGap() && spool.quarantineCount()==1);
            require(java.util.Arrays.equals(before,Files.readAllBytes(tmp)));
            require(spool.admit(capture(s,4)));
            System.out.println("TORN partialBytes="+before.length+" confirmed=0 recovered=0 diagnostic=1 neighbour=1 gap=true");
        }
    }
}
