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
    private final NavigableMap<String,String> owners = new TreeMap<>();
    private final Set<String> unavailable = new HashSet<>();
    private final NativeGroupWriter writer;
    private long bytes;
    private record Segment(int version,List<Frame> frames) {}
    private final LongAdder selectionNanos=new LongAdder();
    private final LongAdder validationNanos=new LongAdder();
    private final LongAdder retirementNanos=new LongAdder();
    private final LongAdder reads=new LongAdder();

    public long selectionNanos() { return selectionNanos.sum(); }
    public long validationNanos() { return validationNanos.sum(); }
    public long retirementNanos() { return retirementNanos.sum(); }
    public long reads() { return reads.sum(); }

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
                            try { frames=read(name).pending(); }
                            catch (Corrupt corrupt) {
                                quarantine(name);
                                if (owners.size()+poisoned>settings.maxPending() || bytes>settings.maxBytes())
                                    throw new IOException("Existing quarantine exceeds capacity");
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
        return "capture-"+c.generation()+"-"+"0".repeat(19-Long.toString(c.frame()).length())+c.frame()+".ready";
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
        if (!dhan && (count==0 || count>4096)) return false;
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

    java.util.concurrent.CompletionStage<Boolean> defer(Frame frame) throws IOException {
        if (writer==null || !settings.flush().deferSocket()) throw new IOException("Deferred admission disabled");
        // Invalid wire input is rare. Preserve its separate durable diagnostic route.
        if (!groupable(frame)) return java.util.concurrent.CompletableFuture.completedFuture(admit(frame));
        return writer.submit(frame);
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
                if (!read(existing).pending().contains(frame)) throw new IllegalStateException("Conflicting pending frame");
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
        // A legacy segment may still own the filename of an isolated invalid leader.
        // ATOMIC_MOVE alone is allowed to replace an existing target on some filesystems.
        if (files.containsKey(key)) throw new IOException("Capture filename still in custody");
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

    private static final class Corrupt extends IOException {
        Corrupt(String reason) { super(reason); }
    }

    // A cursor identifies the acknowledged prefix of structurally valid members.
    // Bind it to these exact sealed bytes. Never rely on a bare integer in a filename.
    private record Page(String base, String hash, int skipped, List<Frame> pending, boolean damaged) {
        String cursor(int count) {
            String proof=digest((hash+":"+count).getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            return base.replace(".group.ready",".p"+count+"-"+proof+".group.ready");
        }
    }

    private Page read(String key) throws IOException {
        var path=settings.directory().resolve(key);
        boolean group=key.endsWith(".group.ready");
        long length=Files.size(path);
        if (length>(group?segmentLimit():settings.maxFileBytes()))
            throw new IOException("Restore original spool limits");
        if (length<HEADER) throw new Corrupt("Bad capture length");
        byte[] record;
        try (var input=Files.newInputStream(path)) { record=input.readNBytes((int)length); }
        if (record.length!=length) throw new IOException("Incomplete native read");
        if (ByteBuffer.wrap(record).getInt()!=length-HEADER) throw new Corrupt("Torn native capture");
        byte[] body=Arrays.copyOfRange(record,HEADER,record.length);
        String hash=digest(body);
        if (!hash.equals(new String(record,4,64,java.nio.charset.StandardCharsets.US_ASCII)))
            throw new Corrupt("Capture checksum mismatch");
        try {
            if (!group) {
                Frame frame=json.readValue(body,Frame.class);
                if (!name(frame.capture()).equals(key)) throw new Corrupt("Capture identity mismatch");
                return new Page(key,hash,0,List.of(frame),false);
            }
            var segment=json.readValue(body,Segment.class);
            var frames=segment.frames();
            if (segment.version()!=1) throw new IOException("Unsupported segment version");
            if (frames.size()<2) throw new Corrupt("Invalid native segment");
            if (frames.size()>settings.flush().records()) throw new IOException("Restore original group count");
            String base=groupKey(frames.getFirst());
            String previous="";
            var valid=new ArrayList<Frame>();
            for (Frame frame:frames) {
                String member=name(frame.capture());
                if (member.compareTo(previous)<=0) throw new Corrupt("Invalid member sequence");
                previous=member;
                if (frame.payload().length()>4L*((settings.maxFrameBytes()+2)/3))
                    throw new IOException("Restore original frame limit");
                if (Base64.getDecoder().decode(frame.payload()).length>settings.maxFrameBytes())
                    throw new IOException("Restore original frame limit");
                if (groupable(frame)) valid.add(frame);
            }
            if (valid.isEmpty()) throw new Corrupt("No framed members");
            var page=new Page(base,hash,0,valid,valid.size()!=frames.size());
            if (base.equals(key)) return page;
            for (int i=1;i<valid.size();i++)
                if (page.cursor(i).equals(key))
                    return new Page(base,hash,i,valid.subList(i,valid.size()),page.damaged());
            throw new Corrupt("Invalid segment cursor");
        } catch (com.fasterxml.jackson.core.JsonProcessingException | IllegalArgumentException | NullPointerException invalid) {
            throw new Corrupt("Invalid capture encoding");
        }
    }

    public interface Sender {
        SidecarMessage.Observed send(Frame frame) throws IOException, InterruptedException;
    }

    private synchronized void quarantine(String key) throws IOException {
        if (closed) throw new IOException("Native owner closed");
        if (Files.exists(settings.directory().resolve(key+".bad"))) throw new IOException("Existing quarantine");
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

    // The snapshot is the selection boundary. Later admissions compete on the next pass.
    // Segment membership (including a concurrent writer's flush order) has no ordering authority.
    private synchronized Map<String,Integer> prefix() throws IOException {
        Map<String,Integer> take=new LinkedHashMap<>();
        if (closed || owners.isEmpty()) return take;
        int limit=settings.flush().records()==1 ? 1 : Math.min(64,settings.batch());
        long budget=0;
        for (var entry:owners.entrySet()) {
            String key=entry.getValue();
            if (unavailable.contains(key)) continue;
            if (!take.containsKey(key)) {
                budget+=files.get(key);
                if (budget>8L*1024*1024) break;
            }
            take.merge(key,1,Integer::sum);
            if (--limit==0) break;
        }
        if (take.isEmpty()) throw new IOException("Original capture binding unavailable");
        return take;
    }

    private boolean bound(Frame frame) {
        var c=frame.capture();
        return settings.authority().equals(c.authority()) && c.master().equals(settings.master())
                && c.mapping()==settings.mapping() && c.topic().equals(settings.topic());
    }

    private void retire(String key,Page page,int count) throws IOException {
        var path=settings.directory().resolve(key);
        var group=page.pending();
        if (count<group.size()) {
            // The file itself is immutable. A crash leaves either the old (retry)
            // or new (confirmed prefix) name. Retain the original byte charge and age.
            String next=page.cursor(page.skipped()+count);
            var dest=settings.directory().resolve(next);
            if (Files.exists(dest)) throw new IOException("Overlapping replay cursor");
            Files.move(path,dest,StandardCopyOption.ATOMIC_MOVE);
            files.put(next,files.remove(key));
            creation.put(next,creation.remove(key));
            for (Frame f:group.subList(count,group.size()))
                owners.replace(name(f.capture()),key,next);
        } else if (page.damaged()) {
            quarantine(key);
            return;
        } else {
            Files.delete(path);
            bytes-=files.remove(key);
            creation.remove(key);
        }
        for (Frame frame:group.subList(0,count)) owners.remove(name(frame.capture()),key);
    }

    public int stepGroup(BatchSender sender) throws IOException, InterruptedException {
        synchronized (replay) {
            long started=System.nanoTime();
            var selected=prefix();
            if (selected.isEmpty()) return 0;
            var pages=new HashMap<String,Page>();
            var frames=new ArrayList<Frame>();
            for (var entry:selected.entrySet()) {
                String key=entry.getKey();
                Page page;
                try { page=read(key); }
                catch (Corrupt corrupt) { quarantine(key); throw corrupt; }
                if (page.pending().stream().anyMatch(f->!bound(f))) {
                    synchronized (this) { unavailable.add(key); }
                    throw new IOException("Original capture binding unavailable");
                }
                reads.increment();
                pages.put(key,page);
                frames.addAll(page.pending().subList(0,entry.getValue()));
            }
            frames.sort(Comparator.comparing((Frame f)->f.capture().generation().toString())
                    .thenComparingLong(f->f.capture().frame()));
            // A singleton control, heartbeat or malformed message takes the attributable
            // Observe route. Cut at its actual position, even inside another file's range.
            int end=0;
            for (Frame frame:frames) {
                if (!groupable(frame)) {
                    if (end==0) end=1;
                    break;
                }
                end++;
            }
            if (end<frames.size()) {
                frames.subList(end,frames.size()).clear();
                selected.clear();
                synchronized(this) {
                    for (Frame f:frames) selected.merge(owners.get(name(f.capture())),1,Integer::sum);
                }
            }
            selectionNanos.add(System.nanoTime()-started);
            attempts.add(frames.size());
            List<SidecarMessage.Observed> replies;
            try { replies=sender.send(List.copyOf(frames)); }
            catch (MalformedFrame invalid) {
                if (frames.size()==1 && !groupable(frames.getFirst()))
                    quarantine(selected.keySet().iterator().next());
                throw invalid;
            }
            started=System.nanoTime();
            if (replies.size()!=frames.size()) throw new IOException("Incomplete group response");
            int packets=0;
            for (int i=0;i<frames.size();i++) {
                var reply=replies.get(i);
                check(frames.get(i),reply,settings);
                packets+=reply.results().size();
            }
            validationNanos.add(System.nanoTime()-started);
            started=System.nanoTime();
            synchronized(this) {
                if (closed) return 0;
                for (var entry:selected.entrySet())
                    retire(entry.getKey(),pages.get(entry.getKey()),entry.getValue());
                acknowledged.add(packets);
            }
            retirementNanos.add(System.nanoTime()-started);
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
