package com.marketdata.rustsidecar.nativefeed;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.marketdata.rustsidecar.protocol.ControlMessage;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import static com.marketdata.rustsidecar.nativefeed.RecoveryProof.*;

public final class CodecCost {
    static volatile int guard;
    public static void main(String[] args)throws Exception {
        var config=config(Files.createTempDirectory("encoding-"),false);
        var mapper=new ObjectMapper();
        mapper.writerFor(ControlMessage.ObserveGroup.class);
        mapper.writerFor(NativeWire.Frame.class);
        var direct=mapper.writer().without(SerializationFeature.INDENT_OUTPUT);
        var frames=new ArrayList<NativeWire.Frame>();
        for(int i=2;i<34;i++)frames.add(capture(config,i));
        int n=Integer.parseInt(args[0]);
        for(int i=0;i<n;i++) {
            var group=new ControlMessage.ObserveGroup(Integer.toString(i),frames);
            byte[][] enc=new byte[2][];
            long[] ns=new long[2];
            for(int k=0;k<2;k++) {
                int method=(k+i)%2;
                long start=System.nanoTime();
                if(method==0)enc[0]=(mapper.valueToTree(group).toString()+"\n").getBytes(StandardCharsets.UTF_8);
                else{
                    byte[] body=direct.writeValueAsBytes(group);
                    enc[1]=Arrays.copyOf(body,body.length+1);
                    enc[1][body.length]='\n';
                }
                ns[method]=System.nanoTime()-start;
            }
            require(Arrays.equals(enc[0],enc[1]));
            guard+=enc[0].length;
            System.out.println("CODEC "+i+" "+ns[0]+" "+ns[1]+" "+enc[0].length);
        }
    }
}
