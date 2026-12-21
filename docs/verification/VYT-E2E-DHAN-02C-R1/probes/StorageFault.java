package com.marketdata.rustsidecar.nativefeed;

import java.time.Instant;
import java.io.IOException;
import java.util.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import com.marketdata.observation.Delivery;
import com.fasterxml.jackson.databind.ObjectMapper;
import static org.mockito.Mockito.*;

public class StorageFault {
    public static void main(String[] args) throws Exception {
        var dir=Files.createTempDirectory("offline-storage-");
        var settings=new NativeSettings(dir,"offline","isolated",new UUID(1,1),1,
                List.of(new NativeSettings.Binding("DHAN",1,2,new UUID(1,2),"X","S",0)),
                1024,4096,10,40960,0,1,100,10,100,500,2000);
        var frame=NativeWire.Frame.of(settings,"dhan","test",new byte[]{5,12,0,2,1,0,0,0,0,0,0,0},
                new Delivery.Capture(new UUID(1,1),1),Instant.ofEpochSecond(1750000000),1);
        try(var store=new NativeSpool(settings)) {
            var disk=mock(FileChannel.class);
            when(disk.write(any(ByteBuffer.class))).thenThrow(new IOException("ENOSPC"));
            try(var channels=mockStatic(FileChannel.class)) {
                channels.when(()->FileChannel.open(any(Path.class), eq(StandardOpenOption.CREATE_NEW),
                        eq(StandardOpenOption.WRITE))).thenReturn(disk);
                try {
                    store.admit(frame);
                    throw new AssertionError();
                } catch(IOException full) {
                    if (!"ENOSPC".equals(full.getMessage()) || store.pending()!=0) throw full;
                }
            }
        }
        try(var store=new NativeSpool(settings)) {
            if (!store.admit(frame)) throw new AssertionError();
        }
        Path ready;
        try(var paths=Files.newDirectoryStream(dir,"*.ready")) { ready=paths.iterator().next(); }
        var mapper=new ObjectMapper();
        var obj=mapper.valueToTree(frame);
        ((com.fasterxml.jackson.databind.node.ObjectNode)obj.get("capture")).remove("authority");
        byte[] body=mapper.writeValueAsBytes(obj);
        byte[] original=ByteBuffer.allocate(68+body.length).putInt(body.length)
                .put(NativeWire.digest(body).getBytes(java.nio.charset.StandardCharsets.US_ASCII)).put(body).array();
        Files.write(ready,original);
        for(int i=0;i<2;i++) try(var reopened=new NativeSpool(settings)) {
            try {
                reopened.step(x->{throw new AssertionError("unbound send");});
                throw new AssertionError();
            } catch(IOException withheld) {
                if (reopened.pending()!=1 || !Arrays.equals(original,Files.readAllBytes(ready))) throw withheld;
            }
        }
        System.out.println("STORAGE writeFault=refused originalV3=held restarts=2 sends=0");
    }
}
