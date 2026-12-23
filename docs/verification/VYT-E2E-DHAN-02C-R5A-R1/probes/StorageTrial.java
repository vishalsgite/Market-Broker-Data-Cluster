package com.marketdata.rustsidecar.nativefeed;

import java.nio.file.*;
import java.nio.channels.FileChannel;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import static java.nio.file.StandardOpenOption.*;

/** Interleaved same-directory durable file trials. Synthetic segment-size buffers only. */
public final class StorageTrial {
    static final int HEADER=68;
    public static void main(String[] args)throws Exception{
        Path dir=Files.createTempDirectory("storage-control");
        int n=Integer.parseInt(args[0]);
        int bytes=Integer.parseInt(args[1]);
        var random=new Random(10013);
        var order=new ArrayList<>(List.of("scatter","single","direct"));
        var cfg=RecoveryProof.config(dir,false);
        var json=RecoveryProof.JSON;
        ByteBuffer direct=ByteBuffer.allocateDirect(bytes+HEADER);
        for(int j=0;j<n;j++){
            Collections.shuffle(order,random);
            for(String method:order) {
                var key="capture-"+UUID.randomUUID()+"-"+String.format("%019d",j)+".group.ready";
                var path=dir.resolve(key);
                var tmp=dir.resolve(key+"."+UUID.randomUUID()+".writing");
                byte[] original=new byte[bytes];
                random.nextBytes(original);
                if(args.length>2){
                    var frames=new ArrayList<NativeWire.Frame>();
                    for(int i=0;i<32;i++)frames.add(RecoveryProof.capture(cfg,j*32+i+2));
                    original=json.writeValueAsBytes(Map.of("version",1,"frames",frames));
                    bytes=original.length;
                    if(direct.capacity()!=bytes+HEADER)direct=ByteBuffer.allocateDirect(bytes+HEADER);
                }
                var pass=NativeWire.digest(original);
                ByteBuffer buf=ByteBuffer.allocate(bytes+HEADER).putInt(bytes).put(pass.getBytes(StandardCharsets.US_ASCII)).put(original).flip();
                long t=System.nanoTime();
                try(var out=FileChannel.open(tmp,CREATE_NEW,WRITE)){
                    while(buf.hasRemaining())out.write(buf);
                    out.force(true);
                }
                long sealed=System.nanoTime();
                Files.move(tmp,path,StandardCopyOption.ATOMIC_MOVE);
                long moved=System.nanoTime();
                long opened,sized,read,checked;
                byte[] body=new byte[bytes];
                var head=ByteBuffer.allocate(HEADER);
                try(var input=FileChannel.open(path,READ,LinkOption.NOFOLLOW_LINKS)){
                    opened=System.nanoTime();
                    long length=input.size();
                    sized=System.nanoTime();
                    if(length!=bytes+HEADER)throw new AssertionError();
                    if(method.equals("scatter")){
                        var v=new ByteBuffer[]{head,ByteBuffer.wrap(body)};
                        while(v[1].hasRemaining())if(input.read(v)<=0)throw new AssertionError();
                    }else{
                        var contents=method.equals("direct")?direct.clear():ByteBuffer.allocate((int)length);
                        while(contents.hasRemaining())if(input.read(contents)<=0)throw new AssertionError();
                        contents.flip().get(head.array()).get(body);
                    }
                    read=System.nanoTime();
                    if(input.size()!=length)throw new AssertionError();
                    checked=System.nanoTime();
                }
                long closed=System.nanoTime();
                if(head.getInt(0)!=body.length || !Arrays.equals(body,original) ||
                   !NativeWire.digest(body).equals(new String(head.array(),4,64,StandardCharsets.US_ASCII)))throw new AssertionError();
                long hashed=System.nanoTime();
                Files.delete(path);
                long removed=System.nanoTime();
                System.out.printf("FILE %d %s %d %d %d %d %d %d %d %d %d %d%n",j,method,sealed-t,moved-sealed,
                        opened-moved,sized-opened,read-sized,checked-read,closed-checked,closed-moved,hashed-closed,removed-hashed);
            }
        }
        Files.delete(dir);
    }
}
