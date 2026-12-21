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
    private long bytes;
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
                    if (name.endsWith(".ready")) files.put(name,size);
                    else poisoned++; // Torn writes and quarantines still count against capacity.
                    if (files.size()+poisoned>settings.maxPending() || bytes>settings.maxBytes())
                        throw new IOException("Existing spool exceeds configured capacity");
                }
            }
        } catch (IOException | RuntimeException failure) {
            channel.close();
            throw failure;
        }
    }

    private static String name(Capture c) {
        return "capture-"+c.generation()+"-"+String.format(Locale.ROOT,"%019d",c.frame())+".ready";
    }

    public synchronized boolean admit(Frame frame) throws IOException {
        if (closed) throw new IOException("Spool closed");
        if (!settings.authority().equals(frame.capture().authority()))
            throw new IOException("Capture authority mismatch");
        String key=name(frame.capture());
        if (files.containsKey(key)) {
            if (!read(key).equals(frame)) throw new IllegalStateException("Conflicting pending frame");
            return false;
        }
        byte[] body=json.writeValueAsBytes(frame);
        int length=Math.addExact(body.length,HEADER);
        if (files.size()+poisoned>=settings.maxPending() || length>settings.maxFileBytes()
                || bytes>settings.maxBytes()-length
                || Files.getFileStore(settings.directory()).getUsableSpace()-length<settings.reserveBytes())
            throw new IOException("Native capacity exhausted");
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
        return true;
    }

    private Frame read(String key) throws IOException {
        var path=settings.directory().resolve(key);
        long length=Files.size(path);
        if (length<HEADER || length>settings.maxFileBytes()) throw new IOException("Bad capture length");
        byte[] record;
        try (var input=Files.newInputStream(path)) { record=input.readNBytes((int)length); }
        if (record.length!=length || ByteBuffer.wrap(record).getInt()!=length-HEADER)
            throw new IOException("Torn native capture");
        byte[] body=Arrays.copyOfRange(record,HEADER,record.length);
        if (!digest(body).equals(new String(record,4,64,java.nio.charset.StandardCharsets.US_ASCII)))
            throw new IOException("Capture checksum mismatch");
        Frame frame=json.readValue(body,Frame.class);
        if (!name(frame.capture()).equals(key)) throw new IOException("Capture identity mismatch");
        return frame;
    }

    public interface Sender {
        SidecarMessage.Observed send(Frame frame) throws IOException, InterruptedException;
    }

    private synchronized void quarantine(String key) throws IOException {
        Files.move(settings.directory().resolve(key),settings.directory().resolve(key+".bad"),
                StandardCopyOption.ATOMIC_MOVE);
        files.remove(key);
        poisoned++;
    }

    private final Object replay = new Object();

    /** A failure leaves the entire original frame for retry. SQL reconciles packet redeliveries. */
    public boolean step(Sender sender) throws IOException, InterruptedException {
        synchronized (replay) {
            String key;
            synchronized(this) {
                if (files.isEmpty() || closed) return false;
                key=files.firstKey();
            }
            Frame frame;
            try { frame=read(key); }
            catch (IOException | RuntimeException corrupt) { quarantine(key); throw corrupt; }
            if (!settings.authority().equals(frame.capture().authority()))
                throw new IOException("Original capture binding unavailable");
            if (!frame.capture().master().equals(settings.master()) || frame.capture().mapping()!=settings.mapping()
                    || !frame.capture().topic().equals(settings.topic()))
                throw new IOException("Restore matching roster before replay");
            attempts.increment();
            SidecarMessage.Observed response;
            try { response=sender.send(frame); }
            catch (MalformedFrame invalid) { quarantine(key); throw invalid; }
            check(frame,response);
            for (var outcome : response.results()) outcome.evidence().verify(settings);
            synchronized(this) {
                if (closed) return false;
                Files.delete(settings.directory().resolve(key));
                bytes-=files.remove(key);
                acknowledged.add(response.results().size());
            }
            return true;
        }
    }

    public static final class MalformedFrame extends IOException {
        public MalformedFrame() { super("Invalid wire frame"); }
    }

    static void check(Frame frame, SidecarMessage.Observed response) throws IOException {
        boolean kite=frame.capture().provider().equals("KITE");
        var src=ByteBuffer.wrap(Base64.getDecoder().decode(frame.payload()));
        if (kite && src.remaining()==1 && response.results().isEmpty()) return;
        if (response.results().isEmpty() || kite && Short.toUnsignedInt(src.getShort())!=response.results().size())
            throw new IOException("Incomplete frame response");
        int ordinal=0;
        for (var outcome:response.results()) {
            Packet packet=outcome.evidence();
            try { NativeSemantics.verify(packet); }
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

    public synchronized int pending() { return files.size(); }
    public synchronized int quarantineCount() { return poisoned; }
    public synchronized long bytes() { return bytes; }
    public long attempts() { return attempts.sum(); }
    public long acknowledgements() { return acknowledged.sum(); }
    public synchronized long ageMillis() {
        try {
            return files.isEmpty()?0:Math.max(0,Instant.now().toEpochMilli()-
                    Files.getLastModifiedTime(settings.directory().resolve(files.firstKey())).toMillis());
        } catch (IOException error) { return -1; }
    }
    @Override public synchronized void close() throws IOException {
        closed=true;
        try { if(lock.isValid()) lock.release(); }
        finally { channel.close(); }
    }
}
