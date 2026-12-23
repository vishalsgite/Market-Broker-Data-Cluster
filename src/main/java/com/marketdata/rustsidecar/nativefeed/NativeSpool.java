package com.marketdata.rustsidecar.nativefeed;

import com.marketdata.observability.metrics.PathTiming;
import static com.marketdata.observability.metrics.PathTiming.Step.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.rustsidecar.protocol.SidecarMessage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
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
    private final NativeDirectoryLease lease;
    private final CoverageEpoch coverage;
    private final Path directory;
    private volatile long lastReceiptNanos;
    long lastReceiptNanos(){return lastReceiptNanos;}
    private final LongAdder verifiedReceipts=new LongAdder();
    private final LongAdder retiredFrames=new LongAdder();
    private final LongAdder retiredFiles=new LongAdder();
    private final Set<String> awaitingRetirement=new HashSet<>();
    private volatile int unresolved;
    private volatile boolean retirementFault;
    public long verifiedReceipts(){return verifiedReceipts.sum();}
    public long retiredFrames(){return retiredFrames.sum();}
    public long retiredFiles(){return retiredFiles.sum();}
    public int unresolvedRetirement(){return unresolved;}
    public boolean retirementFault(){return retirementFault;}
    public boolean holdsLease(){return lease.valid();}

    private final NavigableMap<String,Long> files = new TreeMap<>();
    // Local custody age only. Never use these times as provider or availability clocks.
    private final Map<String,Long> creation = new HashMap<>();
    private final NavigableMap<String,String> owners = new TreeMap<>();
    private final Set<String> unavailable = new HashSet<>();
    private final NativeGroupWriter writer;
    private static final int FRAME_LIMIT = 1 << 20;
    private static final int SINGLE_LIMIT = 2 << 20;
    private static final int GROUP_LIMIT = 8 << 20;
    private final Set<String> isolated = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private volatile long bytes;
    private volatile int pendingCount;
    private volatile int withheld;
    private volatile long oldest;
    private volatile boolean gap;
    private volatile boolean stopping;
    private final java.util.concurrent.CompletableFuture<Void> released = new java.util.concurrent.CompletableFuture<>();
    private boolean closeStarted;

    private record Segment(int version,List<Frame> frames) {}
    private final LongAdder selectionNanos=new LongAdder();
    private final LongAdder validationNanos=new LongAdder();
    private final LongAdder retirementNanos=new LongAdder();
    private final LongAdder prefixNanos=new LongAdder();
    private final LongAdder readNanos=new LongAdder();
    private final LongAdder hashNanos=new LongAdder();
    private final LongAdder serializeNanos=new LongAdder();
    private final LongAdder forceNanos=new LongAdder();
    private final LongAdder renameNanos=new LongAdder();
    private final LongAdder retirementWait=new LongAdder();
    private final LongAdder reads=new LongAdder();

    public long selectionNanos() { return selectionNanos.sum(); }
    public long validationNanos() { return validationNanos.sum(); }
    public long retirementNanos() { return retirementNanos.sum(); }
    /** Cumulative monotonic nanoseconds. The component intervals may overlap. */
    public String profile() {
        return prefixNanos.sum()+" "+readNanos.sum()+" "+hashNanos.sum()+" "+serializeNanos.sum()+" "
                +forceNanos.sum()+" "+renameNanos.sum()+" "+retirementWait.sum()+" "
                +(writer==null ? "0 0" : writer.profile());
    }
    public long reads() { return reads.sum(); }

    private final LongAdder flushes=new LongAdder();
    private final LongAdder flushNanos=new LongAdder();

    public long flushes() { return flushes.sum(); }
    public long flushNanos() { return flushNanos.sum(); }
    int admissionWaitMillis() {
        Integer wait=settings.flush().admissionWaitMillis();
        return wait==null ? settings.ackMillis() : wait;
    }
    int waiting() { return writer==null ? 0 : writer.waiting(); }
    long admissionWaits() { return writer==null ? 0 : writer.waits(); }
    boolean saturated() { return writer!=null && queued()>=settings.flush().queue(); }
    public int queued() { return writer==null?0:writer.queued(); }
    private volatile int poisoned;
    private volatile boolean closed;
    // An interrupted producer may still be recording a refusal even after the
    // worker exits. Never finish its coverage epoch during that transition.
    private final Object submissions=new Object();
    private int submitting;

    private void beginSubmission() throws IOException {
        synchronized (submissions) {
            if (stopping) throw new IOException("Native admission fenced");
            submitting++;
        }
    }
    private void endSubmission() {
        synchronized (submissions) {
            if (--submitting==0) submissions.notifyAll();
        }
    }
    private final LongAdder attempts = new LongAdder();
    private final LongAdder acknowledged = new LongAdder();

    private final Runnable authorizeGroup;

    public NativeSpool(NativeSettings settings) throws IOException {
        this(settings, () -> {});
    }

    NativeSpool(NativeSettings settings, Runnable authorizeGroup) throws IOException {
        this.authorizeGroup = java.util.Objects.requireNonNull(authorizeGroup);
        this.settings = settings;
        directory=Files.createDirectories(settings.directory()).toRealPath();
        Path dir=directory;
        lease=new NativeDirectoryLease(dir);
        try {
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
                            if (size > GROUP_LIMIT) throw new IOException("Restore original segment limits");
                            List<Frame> frames;
                            try { frames=read(name).pending(); }
                            catch (Corrupt corrupt) {
                                quarantine(name);
                                if (owners.size()+poisoned>settings.maxPending() || bytes>settings.maxBytes())
                                    throw new IOException("Existing quarantine exceeds capacity");
                                continue;
                            }
                            for (Frame frame:frames) claim(name(frame.capture()),name);
                        } else claim(name,name);
                    }
                    else {
                        poisoned++;
                        if (name.endsWith(".ready.bad") && !name.endsWith(".group.ready.bad"))
                            isolated.add(name.substring(0,name.length()-4));
                        if (name.endsWith(".writing")) {
                            gap=true;
                            // Both legacy and nonce-suffixed temporaries reserve
                            // the known leading coordinate until operator review.
                            int suffix=name.indexOf('.');
                            String leader=name.substring(0,suffix)+".ready";
                            isolated.add(leader);
                        }
                    }
                    if (owners.size()+poisoned>settings.maxPending() || bytes>settings.maxBytes())
                        throw new IOException("Existing spool exceeds configured capacity");
                }
            }
            // R3 may have left both a ready file and an earlier diagnostic.
            // Reconcile after the scan, independently of directory order.
            for (String member:List.copyOf(isolated)) {
                String file=owners.get(member);
                if (member.equals(file)) quarantine(file);
                else if (file!=null) unavailable.add(file);
            }
            withheld=unavailable.size();
            refresh();
            // Resolve the actual custody codecs without creating a capture.
            for (var type:List.of(Frame.class,Segment.class,Capture.class)) {
                json.writerFor(type);
                json.readerFor(type);
            }
            NativeWire.prepareBinding(json, settings);
            coverage=new CoverageEpoch(dir,settings,lease);
            gap |= coverage.inherited();
            writer=settings.flush().records()==1?null:new NativeGroupWriter(this,settings.flush());
        } catch (IOException | RuntimeException | Error failure) {
            try { lease.close(); } catch (IOException releaseFailure) { failure.addSuppressed(releaseFailure); }
            throw failure;
        }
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
        if (bytes.length==0 || bytes.length>FRAME_LIMIT) return false;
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
        beginSubmission();
        try {
            requireAdmission(frame);
            if (writer==null || !settings.flush().deferSocket()) throw new IOException("Deferred admission disabled");
            if (!groupable(frame)) return java.util.concurrent.CompletableFuture.completedFuture(seal(List.of(frame))[0]);
            return writer.submit(frame);
        } catch (IOException rejected) {
            lost(frame,"ADMISSION_REJECTED");
            throw rejected;
        } finally { endSubmission(); }
    }

    private static void limit(Frame frame,int maximum) throws IOException {
        String value=frame.payload();
        if (value.length()>4L*((maximum+2)/3)
                || (value.length()*3L/4>maximum && Base64.getDecoder().decode(value).length>maximum))
            throw new IOException("Capture over limit");
    }
    private void requireAdmission(Frame frame) throws IOException {
        if (!writerAvailable()) throw new IOException("Native writer unavailable");
        limit(frame,settings.maxFrameBytes());
        if (!isolated.isEmpty() && isolated.contains(name(frame.capture())))
            throw new IOException("Capture identity quarantined");
    }
    public boolean admit(Frame frame) throws IOException {
        beginSubmission();
        try { return admitRegistered(frame); }
        finally { endSubmission(); }
    }

    private boolean admitRegistered(Frame frame) throws IOException {
        try { requireAdmission(frame); }
        catch (IOException rejected) {
            lost(frame,"ADMISSION_REJECTED");
            throw rejected;
        }
        if (writer==null || !groupable(frame)) {
            try { return seal(List.of(frame))[0]; }
            catch (IOException failure) {
                lost(frame,"SEAL_UNCONFIRMED");
                throw failure;
            }
        }
        return writer.admit(frame);
    }

    boolean[] seal(List<Frame> input) throws IOException {
        var waiting = PathTiming.start(WRITER_LOCK);
        synchronized (this) {
            waiting.close();
            return sealLocked(input);
        }
    }

    private boolean[] sealLocked(List<Frame> input) throws IOException {
        if (!lease.valid() || closed || (stopping && (writer==null || !writer.isWriter())) || input.isEmpty() || input.size()>settings.flush().records())
            throw new IOException("Invalid group or closed writer");
        var result=new boolean[input.size()];
        var unique=new TreeMap<String,Frame>();
        for (int i=0;i<input.size();i++) {
            var frame=input.get(i);
            limit(frame,settings.maxFrameBytes());
            if (!bound(frame))
                throw new IOException("Capture authority mismatch");
            String member=name(frame.capture());
            // An isolated identity is never a positive duplicate. Refuse both exact
            // copies and conflicts. Do not allocate a fresh file on every retry.
            if (isolated.contains(member)) throw new IOException("Capture identity quarantined");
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
        long encoded=System.nanoTime();
        byte[] body;
        long position = first.capture().frame();
        try (var interval = PathTiming.start(SERIALIZE, position)) {
            body=json.writeValueAsBytes(single?first:new Segment(1,members));
        }
        serializeNanos.add(System.nanoTime()-encoded);
        int length=Math.addExact(body.length,HEADER);
        try (var interval = PathTiming.start(RESERVE, position)) {
            if (owners.size()+poisoned>settings.maxPending()-members.size()
                    || length>(single?settings.maxFileBytes():segmentLimit())
                    || bytes>settings.maxBytes()-length
                    || Files.getFileStore(directory).getUsableSpace()-length<settings.reserveBytes())
                throw new IOException("Native capacity exhausted");
        }
        // This exact immutable group is authorized once. Delayed writes may complete
        // under that decision. A waiting memory offer has no such authority.
        try (var interval = PathTiming.start(SEAL_CHECK, position)) {
            authorizeGroup.run();
        }
        long start=System.nanoTime();
        // Never reuse a torn writer's temporary path.
        var tmp=directory.resolve(key+"."+UUID.randomUUID()+".writing");
        var buffer=ByteBuffer.allocate(length).putInt(body.length)
                .put(digest(body).getBytes(java.nio.charset.StandardCharsets.US_ASCII)).put(body).flip();
        try {
            FileChannel stream;
            try (var interval = PathTiming.start(FILE_CREATE, position)) {
                stream=FileChannel.open(tmp,CREATE_NEW,WRITE);
            }
            PathTiming closing = null;
            try (stream) {
                try (var interval = PathTiming.start(FILE_WRITE, position)) {
                    while (buffer.hasRemaining()) stream.write(buffer);
                }
                long forcing=System.nanoTime();
                try (var interval = PathTiming.start(FORCE, position)) {
                    stream.force(true);
                }
                forceNanos.add(System.nanoTime()-forcing);
                closing = PathTiming.start(WRITE_CLOSE, position);
            } finally {
                if (closing != null) closing.close();
            }
            long moving=System.nanoTime();
            try (var interval = PathTiming.start(RENAME, position)) {
                Files.move(tmp,directory.resolve(key),StandardCopyOption.ATOMIC_MOVE);
            }
            renameNanos.add(System.nanoTime()-moving);
        } catch (IOException failure) {
            // Do not reuse an uncertain admission or bypass quota accounting.
            gap=true;
            closed=true;
            throw failure;
        }
        bytes+=length;
        files.put(key,(long)length);
        creation.put(key,System.currentTimeMillis());
        for (String member:unique.keySet()) claim(member,key);
        pendingCount=owners.size();
        if (oldest==0) oldest=creation.get(key);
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
        var path=directory.resolve(key);
        boolean group=key.endsWith(".group.ready");
        long io=System.nanoTime();
        // Size and read the same opened file. Never satisfy replay from an
        // admission cache. Every selected record still passes the full digest.
        byte[] contents;
        FileChannel input;
        try (var interval = PathTiming.start(READ_OPEN)) {
            input=FileChannel.open(path,READ,LinkOption.NOFOLLOW_LINKS);
        }
        PathTiming closing = null;
        try (input) {
            long length;
            try (var interval = PathTiming.start(READ_SIZE)) {
                length=input.size();
            }
            if (length>(group?GROUP_LIMIT:SINGLE_LIMIT))
                throw new IOException("Unsupported native file size");
            if (length<HEADER) throw new Corrupt("Bad capture length");
            contents = new byte[(int)length];
            var target = ByteBuffer.wrap(contents);
            try (var interval = PathTiming.start(READ_CONTENT)) {
                while (target.hasRemaining()) {
                    if (input.read(target) <= 0) throw new IOException("Incomplete native read");
                }
            }
            try (var interval = PathTiming.start(READ_SIZE)) {
                if (input.size()!=length) throw new IOException("Native file changed while reading");
            }
            closing = PathTiming.start(READ_CLOSE);
        } finally {
            if (closing != null) closing.close();
        }
        readNanos.add(System.nanoTime()-io);
        int payloadBytes = contents.length - HEADER;
        if (ByteBuffer.wrap(contents).getInt() != payloadBytes) throw new Corrupt("Torn native capture");
        long hashing=System.nanoTime();
        String hash;
        try (var interval = PathTiming.start(DIGEST)) {
            hash=digest(contents, HEADER, payloadBytes);
        }
        hashNanos.add(System.nanoTime()-hashing);
        if (!hash.equals(new String(contents,4,64,java.nio.charset.StandardCharsets.US_ASCII)))
            throw new Corrupt("Capture checksum mismatch");
        try (var interval = PathTiming.start(DECODE)) {
            if (!group) {
                Frame frame=json.readValue(contents, HEADER, payloadBytes, Frame.class);
                limit(frame,FRAME_LIMIT);
                if (!name(frame.capture()).equals(key)) throw new Corrupt("Capture identity mismatch");
                return new Page(key,hash,0,List.of(frame),false);
            }
            var segment=json.readValue(contents, HEADER, payloadBytes, Segment.class);
            var frames=segment.frames();
            if (segment.version()!=1) throw new IOException("Unsupported segment version");
            if (frames.size()<2) throw new Corrupt("Invalid native segment");
            if (frames.size()>64) throw new IOException("Unsupported native group count");
            String base=groupKey(frames.getFirst());
            String previous="";
            var valid=new ArrayList<Frame>();
            for (Frame frame:frames) {
                String member=name(frame.capture());
                if (member.compareTo(previous)<=0) throw new Corrupt("Invalid member sequence");
                previous=member;
                limit(frame,FRAME_LIMIT);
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
        // A recovered file can predate an existing diagnostic or have a reused
        // cursor name. Retain both under the directory lock and the original quota.
        var dir=directory;
        var destination=dir.resolve(key+".bad");
        if (!Files.notExists(destination,LinkOption.NOFOLLOW_LINKS))
            destination=dir.resolve(key+"."+UUID.randomUUID()+".bad");
        if (!Files.notExists(destination,LinkOption.NOFOLLOW_LINKS))
            throw new IOException("Cannot reserve diagnostic name");
        Files.move(dir.resolve(key),destination,StandardCopyOption.ATOMIC_MOVE);
        if (!key.endsWith(".group.ready")) isolated.add(key);
        files.remove(key);
        creation.remove(key);
        owners.values().removeIf(key::equals);
        awaitingRetirement.removeIf(k->!owners.containsKey(k));
        unresolved=awaitingRetirement.size();
        retirementFault=unresolved!=0;
        poisoned++;
        refresh();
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
        if (!lease.valid() || closed || stopping || owners.isEmpty()) return take;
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
        var path=directory.resolve(key);
        var group=page.pending();
        if (count<group.size()) {
            // The file itself is immutable. A crash leaves either the old (retry)
            // or new (confirmed prefix) name. Retain the original byte charge and age.
            String next=page.cursor(page.skipped()+count);
            var dest=directory.resolve(next);
            if (Files.exists(dest)) throw new IOException("Overlapping replay cursor");
            try (var interval = PathTiming.start(CURSOR)) {
                Files.move(path,dest,StandardCopyOption.ATOMIC_MOVE);
            }
            files.put(next,files.remove(key));
            creation.put(next,creation.remove(key));
            for (Frame f:group.subList(count,group.size()))
                owners.replace(name(f.capture()),key,next);
        } else if (page.damaged()) {
            quarantine(key);
            return;
        } else {
            try (var interval = PathTiming.start(DELETE)) {
                Files.delete(path);
            }
            bytes-=files.remove(key);
            creation.remove(key);
        }
        for (Frame frame:group.subList(0,count)) owners.remove(name(frame.capture()),key);
    }

    public int stepGroup(BatchSender sender) throws IOException, InterruptedException {
        var waiting = PathTiming.start(REPLAY_LOCK);
        synchronized (replay) {
            waiting.close();
            long started=System.nanoTime();
            Map<String,Integer> selected;
            try (var interval = PathTiming.start(PREFIX)) {
                selected=prefix();
            }
            if (selected.isEmpty()) return 0;
            var selection = PathTiming.start(SELECT);
            prefixNanos.add(System.nanoTime()-started);
            var pages=new HashMap<String,Page>();
            var frames=new ArrayList<Frame>();
            for (var entry:selected.entrySet()) {
                String key=entry.getKey();
                Page page;
                try { page=read(key); }
                catch (Corrupt corrupt) { quarantine(key); throw corrupt; }
                if (page.pending().stream().anyMatch(f->!bound(f))) {
                    synchronized (this) { unavailable.add(key); withheld=unavailable.size(); }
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
            selection.close();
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
            var validating = PathTiming.start(VALIDATE, frames.getFirst().capture().frame());
            var packets=new HashMap<String,Integer>();
            for (int i=0;i<frames.size();i++) {
                var reply=replies.get(i);
                check(frames.get(i),reply,settings);
                int count=reply.results().size();
                if (count>0) lastReceiptNanos=System.nanoTime();
                verifiedReceipts.add(count);
                packets.merge(name(frames.get(i).capture()),count,Integer::sum);
            }
            validating.close();
            validationNanos.add(System.nanoTime()-started);
            started=System.nanoTime();
            var retiringLock = PathTiming.start(RETIRE_LOCK);
            synchronized(this) {
                retiringLock.close();
                retirementWait.add(System.nanoTime()-started);
                if (closed || !lease.valid()) throw new IOException("Native ownership unavailable");
                try {
                    for (var entry:selected.entrySet()) {
                        Page page=pages.get(entry.getKey());
                        var retiring=page.pending().subList(0,entry.getValue());
                        retire(entry.getKey(),page,entry.getValue());
                        // Count only successfully retired coordinates. Repeated
                        // physical receipts are tracked separately, including retries.
                        for(Frame f:retiring) {
                            var id=name(f.capture());
                            acknowledged.add(packets.remove(id));
                            awaitingRetirement.remove(id);
                        }
                        retiredFrames.add(retiring.size());
                        if(retiring.size()==page.pending().size()) retiredFiles.increment();
                    }
                } catch(IOException | RuntimeException failure) {
                    awaitingRetirement.addAll(packets.keySet());
                    throw failure;
                } finally {
                    awaitingRetirement.removeIf(k->!owners.containsKey(k));
                    unresolved=awaitingRetirement.size();
                    retirementFault=unresolved!=0;
                    refresh();
                    retirementNanos.add(System.nanoTime()-started);
                }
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

    private void refresh() {
        pendingCount=owners.size();
        oldest=creation.isEmpty()?0:Collections.min(creation.values());
    }
    // Health probes must not wait behind a disk force.
    public int pending() { return pendingCount; }
    public int quarantineCount() { return poisoned; }
    public long bytes() { return bytes; }
    public int unavailableFiles() { return withheld; }
    public boolean coverageGap() { return gap; }
    void uncertain() { gap=true; }
    void transportGap(String connection,String reason) {
        gap=true;
        coverage.disconnect(connection,reason);
    }
    void lost(Frame frame, String reason) {
        gap=true;
        coverage.record(frame,reason);
    }
    boolean coverageDetailFailed() { return coverage.detailFailed(); }
    public boolean writerAvailable() {
        return !coverage.detailFailed() && lease.valid() && !stopping && !closed && (writer==null || writer.available());
    }
    public long attempts() { return attempts.sum(); }
    public long acknowledgements() { return acknowledged.sum(); }
    public long ageMillis() {
        long time=oldest;
        return time==0?0:Math.max(0,System.currentTimeMillis()-time);
    }

    // Fence submissions immediately. Ownership must outlive both disk and IPC
    // operations even if the caller's drain budget expires.
    void fence() {
        stopping=true;
        if (writer!=null) writer.stop();
    }
    private void release() {
        try {
            if (writer!=null) writer.awaitStop();
            synchronized (submissions) {
                while (submitting!=0) submissions.wait();
            }
            synchronized (replay) {
                synchronized (this) {
                    closed=true;
                    synchronized (coverage) {
                        try {
                            if (!gap) {
                                gap=true;
                                if (coverage.finish()) gap=false;
                            }
                        } finally {
                            lease.close();
                        }
                    }
                }
            }
            released.complete(null);
        } catch (Exception failure) {
            released.completeExceptionally(failure);
        }
    }
    @Override public void close() throws IOException {
        fence();
        synchronized (released) {
            if (!closeStarted) {
                closeStarted=true;
                Thread.ofPlatform().daemon().name("native-owner-release").start(this::release);
            }
        }
        try {
            released.get(settings.drainMillis(),java.util.concurrent.TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Native close interrupted",interrupted);
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException failure) {
            throw new IOException("Native close unresolved",failure);
        }
    }
}
