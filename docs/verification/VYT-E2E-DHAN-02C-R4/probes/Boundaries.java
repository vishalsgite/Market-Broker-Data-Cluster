package com.marketdata.rustsidecar.nativefeed;

import com.marketdata.observation.Delivery;
import com.sun.jdi.*;
import com.sun.jdi.event.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;

public final class Boundaries {
    static NativeSettings config(Path dir) {
        return new NativeSettings(dir,"shadow-test","isolated",new UUID(2,3),1,
                List.of(new NativeSettings.Binding("KITE",257,null,new UUID(1,2),"X","I",2)),
                1024,4096,32,1048576,0,2,2000,20,100,500,3000,
                new NativeSettings.Flush(2,1000000,4,true));
    }
    static void child(String stage,Path dir) throws Exception {
        var settings=config(dir);
        var disk=new NativeSpool(settings);
        var results=new ArrayList<CompletableFuture<Boolean>>();
        synchronized(disk) {
            for(int i=1;i<=2;i++) {
                var frame=NativeWire.Frame.of(settings,"kite","fixture",
                        HexFormat.of().parseHex("000100080000010100002ee1"),
                        new Delivery.Capture(new UUID(3,4),i),Instant.ofEpochSecond(1750000000),i);
                results.add(disk.defer(frame).toCompletableFuture());
            }
            if("B".equals(stage)) {
                System.out.println("MEMORY submitted="+results.size()+" completed="+
                        results.stream().filter(Future::isDone).count()+" pending="+disk.pending());
                System.out.flush();
                new CountDownLatch(1).await();
            }
        }
        for(var result:results) if(!result.get()) throw new AssertionError();
        disk.stepGroup(frames->{throw new java.io.IOException("no sender");});
    }

    public static void main(String[] args)throws Exception {
        if(args.length==2){child(args[0],Path.of(args[1]));return;}
        var anchors=List.of("submit(frame);","MEMORY","var admitted=spool.seal",
                "while (buffer.hasRemaining()) stream.write","stream.force(true);","Files.move(tmp,",
                "bytes+=length;","result.complete(admitted","sender.send(List.copyOf(frames))");
        for(int i=0;i<anchors.size();i++) {
            String stage=String.valueOf((char)('A'+i));
            Path dir=Files.createTempDirectory("r4-stop");
            String source=(i==2||i==7)?"NativeGroupWriter":"NativeSpool";
            var launcher=Bootstrap.virtualMachineManager().defaultConnector();
            var p=launcher.defaultArguments();
            p.get("main").setValue(Boundaries.class.getName()+" "+stage+" \""+dir+"\"");
            p.get("options").setValue("@"+args[0]);
            var vm=launcher.launch(p);
            boolean hit=false;
            try {
                if(i==1){
                    vm.resume();
                    var line=CompletableFuture.supplyAsync(()->{
                        try{return vm.process().inputReader().readLine();}catch(Exception e){throw new AssertionError(e);}
                    }).get(20,TimeUnit.SECONDS);
                    System.out.println(line);
                    hit="MEMORY submitted=2 completed=0 pending=0".equals(line);
                } else {
                    var requests=vm.eventRequestManager();
                    var prepare=requests.createClassPrepareRequest();
                    prepare.addClassFilter(Boundaries.class.getPackageName()+"."+source);
                    prepare.enable();
                    var lines=Files.readAllLines(Path.of("src/main/java/com/marketdata/rustsidecar/nativefeed/"+source+".java"));
                    int pos=0;
                    while(!lines.get(pos).contains(anchors.get(i))) pos++;
                    while(!hit){
                        var set=vm.eventQueue().remove(20000);
                        if(set==null) throw new AssertionError("timeout "+stage);
                        for(var event:set){
                            if(event instanceof ClassPrepareEvent loaded){
                                var location=loaded.referenceType().locationsOfLine(pos+1).getFirst();
                                requests.createBreakpointRequest(location).enable();
                            }
                            if(event instanceof BreakpointEvent) hit=true;
                            if(event instanceof VMDeathEvent) {vm.process().waitFor(2,TimeUnit.SECONDS);System.out.println(new String(vm.process().getErrorStream().readAllBytes()));throw new AssertionError(stage);}
                        }
                        if(!hit)set.resume();
                    }
                }
            }finally{
                vm.process().destroyForcibly().waitFor(20,TimeUnit.SECONDS);
            }
            if(!hit)throw new AssertionError(stage);
            try(var disk=reopen(dir)){
                System.out.println("STOP "+stage+" "+disk.pending()+" "+disk.quarantineCount()+" "+gap(disk));
                if(disk.pending()!=(i>=6?2:0)) throw new AssertionError(stage);
            }
        }
    }
    static NativeSpool reopen(Path dir)throws Exception {
        for(int j=0;;j++)try{return new NativeSpool(config(dir));}
        catch(java.io.IOException e){if(!"Native spool already owned".equals(e.getMessage())||j>=200)throw e;Thread.sleep(25);}
    }
    static String gap(NativeSpool disk)throws Exception{
        try{return disk.getClass().getMethod("coverageGap").invoke(disk).toString();}
        catch(NoSuchMethodException baseline){return "untracked";}
    }
}
