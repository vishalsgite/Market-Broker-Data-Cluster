package com.marketdata.rustsidecar.nativefeed;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.rustsidecar.protocol.SidecarMessage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.LongAdder;

import static java.nio.file.StandardOpenOption.*;
import static com.marketdata.rustsidecar.nativefeed.NativeWire.*;

/** One process owns the directory. Immutable synced files, never a memory-only offer. */
public final class NativeSpool implements AutoCloseable {
    private static final int HEADER = 4 + 64;
    private final ObjectMapper json = new ObjectMapper();
    private final NativeSettings settings;
    private final FileChannel channel;
    private final FileLock lock;
    private final NavigableMap<String,Long> files = new TreeMap<>();
    // Local custody age only. Never use these times as provider or availability clocks.
    private final Map<String,Long> creation = new HashMap<>();
    private final Map<String,String> owners = new HashMap<>();
    private final NativeGroupWriter writer;
    private long bytes;
    private record Segment(int version,List<Frame> frames) {}
    private final LongAdder flushes=new LongAdder();
    private final LongAdder flushNanos=new LongAdder();

    public long flushes() { return flushes.sum(); }
    public long flushNanos() { return flushNanos.sum(); }
    public int queued() { return writer==null?0:writer.queued(); }
    private int poisoned;
    private boolean closed;
    private final LongAdder attempts = new LongAdder();
    private final LongAdder acknowledged = new LongAdder();

    public NativeSpool(NativeSettings settings) throws IOException {
        this.settings = settings;
        Path dir = Files.createDirectories(settings.directory());
        channel = FileChannel.open(dir.resolve("native.lock"), CREATE, WRITE);
        try {
            lock = channel.tryLock();
            if (lock == null) throw new IOException("Native spool already owned");
            try (var entries = Files.newDirectoryStream(dir, "capture-*")) {
                for (Path p: entries) {
                    if (!Files.isRegularFile(p,LinkOption.NOFOLLOW_LINKS))
                        throw new IOException("Unexpected entry in native spool");
                    long size = Files.size(p);
                    bytes = Math.addExact(bytes,size);
                    String name = p.getFileName().toString();
                    if (name.endsWith(".ready")) {
                        files.put(name,size);
                        creation.put(name,Files.getLastModifiedTime(p,LinkOption.NOFOLLOW_LINKS).toMillis());
                        if (name.endsWith(".group.ready")) {
                            if (size > segmentLimit()) throw new IOException("Restore original segment limits");
                            List<Frame> frames;
                            try { frames=read(name); }
                            catch (IOException | RuntimeException corrupt) {
                                quarantine(name);
                                continue;
                            }
                            if (frames.size()>settings.flush().records())
                                throw new IOException("Restore original group count");
                            for (Frame frame:frames) claim(name(frame.capture()),name);
                        } else claim(name,name);
                    }
                    else poisoned++; // Torn writes and quarantines still count against capacity.
                    if (owners.size()+poisoned>settings.maxPending() || bytes>settings.maxBytes())
                        throw new IOException("Existing spool exceeds configured capacity");
                }
            }
        } catch (IOException | RuntimeException failure) {
            channel.close();
            throw failure;
        }
        writer=settings.flush().records()==1?null:new NativeGroupWriter(this,settings.flush());
    }

    private void claim(String member,String owner) throws IOException {
        if (owners.putIfAbsent(member,owner)!=null) throw new IOException("Overlapping native segments");
    }

    private int segmentLimit() { return settings.maxFileBytes()*settings.flush().records(); }

    private static String name(Capture c) {
        return "capture-"+c.generation()+"-"+String.format(Locale.ROOT,"%019d",c.frame())+".ready";
    }

    private static String groupKey(Frame first) {
        return name(first.capture()).replace(".ready",".group.ready");
    }

    // A malformed frame must not trap valid peers in an indivisible replay unit.
    // This is a framing check only. Rust and the independent receipt checker own field interpretation.
    private boolean groupable(Frame frame) {
        var bytes=Base64.getDecoder().decode(frame.payload());
        if (bytes.length==0 || bytes.length>settings.maxFrameBytes()) return false;
        boolean dhan="DHAN".equals(frame.capture().provider());
        var data=ByteBuffer.wrap(bytes);
        if (!dhan && data.remaining()<2) return false;
        int count=dhan?0:Short.toUnsignedInt(data.getShort());
        int packets=0;
        while(data.hasRemaining()) {
            if (data.remaining()<(dhan?8:2)) return false;
            int length=dhan?Short.toUnsignedInt(Short.reverseBytes(data.getShort(data.position()+1)))
                    :Short.toUnsignedInt(data.getShort());
            if (length<8 || length>data.remaining() || ++packets>4096) return false;
            data.position(data.position()+length);
        }
        return dhan || packets==count;
    }

    public boolean admit(Frame frame) throws IOException {
        if (frame.payload().length()>4L*((settings.maxFrameBytes()+2)/3))
            throw new IOException("Capture over limit");
        if (writer!=null && !groupable(frame)) return seal(List.of(frame))[0];
        return writer==null ? seal(List.of(frame))[0] : writer.admit(frame);
    }

    synchronized boolean[] seal(List<Frame> input) throws IOException {
        if (closed || input.isEmpty() || input.size()>settings.flush().records())
            throw new IOException("Invalid group or closed writer");
        var result=new boolean[input.size()];
        var unique=new TreeMap<String,Frame>();
        for (int i=0;i<input.size();i++) {
            var frame=input.get(i);
            if (!settings.authority().equals(frame.capture().authority()))
                throw new IOException("Capture authority mismatch");
            String member=name(frame.capture());
            String existing=owners.get(member);
            if (existing!=null) {
                if (!read(existing).contains(frame)) throw new IllegalStateException("Conflicting pending frame");
                continue;
            }
            var prior=unique.putIfAbsent(member,frame);
            if (prior!=null && !prior.equals(frame)) throw new IllegalStateException("Conflicting group member");
            result[i]=prior==null;
        }
        if (unique.isEmpty()) return result;
        if (unique.size()>1 && unique.values().stream().anyMatch(frame->!groupable(frame)))
            throw new IOException("Unsafe multi-frame boundary");
        var members=List.copyOf(unique.values());
        var first=members.getFirst();
        boolean single=members.size()==1;
        String key=single?name(first.capture()):groupKey(first);
        byte[] body=json.writeValueAsBytes(single?first:new Segment(1,members));
        int length=Math.addExact(body.length,HEADER);
        if (owners.size()+poisoned>settings.maxPending()-members.size()
                || length>(single?settings.maxFileBytes():segmentLimit())
                || bytes>settings.maxBytes()-length
                || Files.getFileStore(settings.directory()).getUsableSpace()-length<settings.reserveBytes())
            throw new IOException("Native capacity exhausted");
        long start=System.nanoTime();
        var tmp=settings.directory().resolve(key+".writing");
        var buffer=ByteBuffer.allocate(length).putInt(body.length)
                .put(digest(body).getBytes(java.nio.charset.StandardCharsets.US_ASCII)).put(body).flip();
        try {
            try (var stream=FileChannel.open(tmp,CREATE_NEW,WRITE)) {
                while (buffer.hasRemaining()) stream.write(buffer);
                stream.force(true);
            }
            Files.move(tmp,settings.directory().resolve(key),StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException failure) {
            // Do not reuse an uncertain admission or bypass quota accounting.
            closed=true;
            throw failure;
        }
        bytes+=length;
        files.put(key,(long)length);
        creation.put(key,System.currentTimeMillis());
        for (String member:unique.keySet()) claim(member,key);
        flushNanos.add(System.nanoTime()-start);
        flushes.increment();
        return result;
    }

    private List<Frame> read(String key) throws IOException {
        var path=settings.directory().resolve(key);
        long length=Files.size(path);
        if (length<HEADER || length>(key.endsWith(".group.ready")?segmentLimit():settings.maxFileBytes())) throw new IOException("Bad capture length");
        byte[] record;
        try (var input=Files.newInputStream(path)) { record=input.readNBytes((int)length); }
        if (record.length!=length || ByteBuffer.wrap(record).getInt()!=length-HEADER)
            throw new IOException("Torn native capture");
        byte[] body=Arrays.copyOfRange(record,HEADER,record.length);
        if (!digest(body).equals(new String(record,4,64,java.nio.charset.StandardCharsets.US_ASCII)))
            throw new IOException("Capture checksum mismatch");
        if (key.endsWith(".group.ready")) {
            var segment=json.readValue(body,Segment.class);
            var frames=segment.frames();
            if (segment.version()!=1 || frames.size()<2 || !groupKey(frames.getFirst()).equals(key))
                throw new IOException("Invalid native segment");
            String previous="";
            for (Frame frame:frames) {
                String member=name(frame.capture());
                if (member.compareTo(previous)<=0) throw new IOException("Invalid member sequence");
                previous=member;
            }
            return List.copyOf(frames);
        }
        Frame frame=json.readValue(body,Frame.class);
        if (!name(frame.capture()).equals(key)) throw new IOException("Capture identity mismatch");
        return List.of(frame);
    }

    public interface Sender {
        SidecarMessage.Observed send(Frame frame) throws IOException, InterruptedException;
    }

    private synchronized void quarantine(String key) throws IOException {
        if (closed) throw new IOException("Native owner closed");
        Files.move(settings.directory().resolve(key),settings.directory().resolve(key+".bad"),
                StandardCopyOption.ATOMIC_MOVE);
        files.remove(key);
        creation.remove(key);
        owners.values().removeIf(key::equals);
        poisoned++;
    }

    private final Object replay = new Object();

    /** A failure leaves the entire original frame for retry. SQL reconciles packet redeliveries. */
    public boolean step(Sender sender) throws IOException, InterruptedException {
        return stepGroup(frames -> {
            var responses=new ArrayList<SidecarMessage.Observed>(frames.size());
            for (Frame frame:frames) responses.add(sender.send(frame));
            return responses;
        })>0;
    }

    public interface BatchSender {
        List<SidecarMessage.Observed> send(List<Frame> frames) throws IOException, InterruptedException;
    }

    public int stepGroup(BatchSender sender) throws IOException, InterruptedException {
        synchronized (replay) {
            var keys=new ArrayList<String>();
            int limit=settings.flush().records()==1 ? 1 : Math.min(64,settings.batch());
            synchronized(this) {
                if (files.isEmpty() || closed) return 0;
                long budget=0;
                for (var file:files.entrySet()) {
                    budget+=file.getValue();
                    if (keys.size()>=limit || budget>8L*1024*1024) break;
                    keys.add(file.getKey());
                }
            }
            var frames=new ArrayList<Frame>();
            var selected=new ArrayList<String>();
            for (String key:keys) {
                List<Frame> group;
                try { group=read(key); }
                catch (IOException | RuntimeException corrupt) { quarantine(key); throw corrupt; }
                if (frames.size()+group.size()>limit) break;
                boolean isolated=group.size()==1 && !groupable(group.getFirst());
                if (isolated && !frames.isEmpty()) break;
                boolean valid=true;
                for (Frame frame:group) {
                    var c=frame.capture();
                    if (!settings.authority().equals(c.authority()) || !c.master().equals(settings.master())
                            || c.mapping()!=settings.mapping() || !c.topic().equals(settings.topic()))
                        valid=false;
                }
                if (!valid && frames.isEmpty()) throw new IOException("Original capture binding unavailable");
                if (!valid) break;
                selected.add(key);
                frames.addAll(group);
                if (isolated) break;
            }
            if (frames.isEmpty()) throw new IOException("No eligible native segment");
            frames.sort(Comparator.comparing(f->name(f.capture())));
            attempts.add(frames.size());
            List<SidecarMessage.Observed> replies;
            try { replies=sender.send(List.copyOf(frames)); }
            catch (MalformedFrame invalid) {
                if (frames.size()==1) quarantine(selected.getFirst());
                throw invalid;
            }
            if (replies.size()!=frames.size()) throw new IOException("Incomplete group response");
            int packets=0;
            for (int i=0;i<frames.size();i++) {
                var reply=replies.get(i);
                check(frames.get(i),reply,settings);
                packets+=reply.results().size();
            }
            synchronized(this) {
                if (closed) return 0;
                for (String key:selected) {
                    Files.delete(settings.directory().resolve(key));
                    bytes-=files.remove(key);
                    creation.remove(key);
                    for (Frame frame:frames) owners.remove(name(frame.capture()),key);
                }
                acknowledged.add(packets);
            }
            return frames.size();
        }
    }

    public static final class MalformedFrame extends IOException {
        public MalformedFrame() { super("Invalid wire frame"); }
    }

    static void check(Frame frame, SidecarMessage.Observed response) throws IOException {
        check(frame,response,null);
    }

    private static void check(Frame frame, SidecarMessage.Observed response, NativeSettings settings) throws IOException {
        boolean kite=frame.capture().provider().equals("KITE");
        var src=ByteBuffer.wrap(Base64.getDecoder().decode(frame.payload()));
        if (kite && src.remaining()==1 && response.results().isEmpty()) return;
        if (response.results().isEmpty() || kite && Short.toUnsignedInt(src.getShort())!=response.results().size())
            throw new IOException("Incomplete frame response");
        int ordinal=0;
        for (var outcome:response.results()) {
            Packet packet=outcome.evidence();
            try { if (settings==null) NativeSemantics.verify(packet); else packet.verify(settings); }
            catch (RuntimeException mismatch) { throw new IOException("Inconsistent native evidence"); }
            var raw=Base64.getDecoder().decode(packet.raw());
            if (!packet.capture().equals(frame.capture()) || packet.packet()!=ordinal++
                    || kite && Short.toUnsignedInt(src.getShort())!=raw.length
                    || !kite && ((raw[1]&255)|((raw[2]&255)<<8))!=raw.length
                    || src.remaining()<raw.length || !src.slice(src.position(),raw.length).equals(ByteBuffer.wrap(raw)))
                throw new IOException("Invalid receipt");
            src.position(src.position()+raw.length);
            if (!"ACKNOWLEDGED".equals(outcome.status())) throw new IOException("Unconfirmed packet");
        }
        if (src.hasRemaining()) throw new IOException("Trailing unacknowledged evidence");
    }

    public synchronized int pending() { return owners.size(); }
    public synchronized int quarantineCount() { return poisoned; }
    public synchronized long bytes() { return bytes; }
    public long attempts() { return attempts.sum(); }
    public long acknowledgements() { return acknowledged.sum(); }
    public synchronized long ageMillis() {
        return creation.isEmpty()?0:Math.max(0,Instant.now().toEpochMilli()-Collections.min(creation.values()));
    }
    @Override public synchronized void close() throws IOException {
        closed=true;
        if (writer!=null) writer.stop();
        try { if(lock.isValid()) lock.release(); }
        finally { channel.close(); }
    }
}
