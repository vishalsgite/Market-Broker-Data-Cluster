package com.marketdata.rustsidecar.nativefeed;

import com.marketdata.observability.metrics.PathTiming;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;
import java.io.*;

/** A finite test recording. Raw JVM data stays outside the repository. */
public final class PathProfile {
    public static final class MeasuredPool extends com.zaxxer.hikari.HikariDataSource {
        @Override public java.sql.Connection getConnection() throws java.sql.SQLException {
            try (var interval = PathTiming.start(PathTiming.Step.POOL)) {
                var target=super.getConnection();
                return (java.sql.Connection) java.lang.reflect.Proxy.newProxyInstance(
                        PathProfile.class.getClassLoader(), new Class<?>[]{java.sql.Connection.class}, (proxy,method,args)->{
                            if(method.getName().equals("equals"))return proxy==args[0];
                            if(method.getName().equals("hashCode"))return System.identityHashCode(proxy);
                            try{
                                if(method.getName().equals("commit")) {
                                    try(var measured=PathTiming.start(PathTiming.Step.JDBC_COMMIT)){
                                        return method.invoke(target,args);
                                    }
                                }
                                return method.invoke(target,args);
                            }catch(java.lang.reflect.InvocationTargetException error){throw error.getCause();}
                        });
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args[0].equals("extract")) {
            for (String name : Arrays.copyOfRange(args, 1, args.length)) extract(name);
            return;
        }
        try (var recording = new Recording()) {
            recording.setMaxSize(256L << 20);
            recording.enable(PathTiming.class).withThreshold(Duration.ZERO).withoutStackTrace();
            for (String event : List.of("jdk.GCPhasePause", "jdk.SafepointBegin", "jdk.DataLoss"))
                recording.enable(event).withThreshold(Duration.ZERO);
            recording.setDestination(Path.of(System.getProperty("out") + ".jfr"));
            recording.start();
            TimedPath.main(args);
        }
    }

    static final long[] BOUNDS = {100_000,500_000,1_000_000,2_000_000,5_000_000,10_000_000,
            20_000_000,50_000_000,100_000_000,250_000_000,500_000_000};
    static final class Histogram {
        long sum, n, max;
        long[] bins = new long[BOUNDS.length+1];
        void add(long v) {
            n++;
            sum += v;
            max = Math.max(max,v);
            int i=0;
            while (i < BOUNDS.length && v > BOUNDS[i]) i++;
            bins[i]++;
        }
        String values() {
            return n+","+sum+","+max+","+Arrays.toString(bins).replaceAll("[\\[\\] ]","");
        }
    }

    record Marker(int number,long start,long end) {}

    static void extract(String name) throws Exception {
        var clocks = new TreeMap<Long,Marker>();
        for (String line:Files.readAllLines(Path.of(name+".log"),java.nio.charset.StandardCharsets.UTF_16)) {
            if (!line.startsWith("CLOCK ")) continue;
            String[] v=line.split(" ");
            long start=Long.parseLong(v[2]), end=Long.parseLong(v[3]);
            clocks.put(start,new Marker(Integer.parseInt(v[1]),start,end));
        }
        var all=new TreeMap<String,Histogram>();
        var pauses=new ArrayList<long[]>();
        long epoch=Long.MAX_VALUE;
        try (var file=new RecordingFile(Path.of(name+".jfr"));
             var events=Files.newBufferedWriter(Path.of(name+".intervals"))) {
            while (file.hasMoreEvents()) {
                var e=file.readEvent();
                String type=e.getEventType().getName();
                if (type.equals("jdk.DataLoss")) throw new AssertionError("JFR data loss");
                var at=e.getStartTime();
                long stamp=at.getEpochSecond()*1_000_000_000+at.getNano();
                if (type.equals("jdk.GCPhasePause") || type.equals("jdk.SafepointBegin")) {
                    pauses.add(new long[]{stamp,e.getDuration().toNanos(),type.equals("jdk.GCPhasePause")?1:0});
                    continue;
                }
                if (!type.equals("mbdc.Path")) continue;
                long start=e.getLong("startNs"),duration=e.getLong("elapsedNs");
                epoch=Math.min(epoch,stamp-start);
                var trial=clocks.floorEntry(start);
                int number=trial==null ? 0 : trial.getValue().number;
                if (trial!=null && start>trial.getValue().end) continue;
                long t=start-(trial==null ? clocks.firstKey() : trial.getKey());
                String phase=e.getString("step");
                long queue=e.getLong("queueNs");
                String key=number+","+phase;
                var h=all.computeIfAbsent(key,k->new Histogram());
                h.add(duration);
                if (phase.equals("COLLECTION")) all.computeIfAbsent(number+",QUEUE_FIRST",k->new Histogram()).add(queue);
                if (t<1_500_000_000L || duration>=20_000_000 || queue>=20_000_000 || h.n==1)
                    events.write(key+","+t+","+duration+","+e.getLong("coordinate")+","+queue+"\n");
            }
            if (epoch==Long.MAX_VALUE) throw new AssertionError("No path events");
            for (var row:pauses) {
                var trial=clocks.floorEntry(row[0]-epoch);
                if(trial==null || row[0]-epoch>trial.getValue().end) continue;
                events.write(trial.getValue().number+","+(row[2]==1?"GC":"SAFEPOINT_BEGIN")+","+
                        (row[0]-epoch-trial.getKey())+","+row[1]+",-1,0\n");
            }
        }
        try (var hist=Files.newBufferedWriter(Path.of(name+".hist"))) {
            for(var e:all.entrySet()) hist.write(e.getKey()+","+e.getValue().values()+"\n");
        }
        System.out.println("EXTRACT "+Path.of(name).getFileName()+" "+all.size());
    }
}
