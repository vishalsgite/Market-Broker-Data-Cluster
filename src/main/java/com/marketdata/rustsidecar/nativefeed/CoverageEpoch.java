package com.marketdata.rustsidecar.nativefeed;

import com.marketdata.observation.Delivery;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Instant;
import java.util.Objects;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.*;

/** A surviving interval is never adopted or auto-cleared by a new execution. */
final class CoverageEpoch {
    private static final byte[] CLEAN="MBDC 2 clean\n".getBytes(StandardCharsets.US_ASCII);
    private final Path marker;
    private final Path gaps;
    private final long detailLimit;
    private volatile boolean detailFailed;
    private boolean ended;
    private final com.fasterxml.jackson.databind.ObjectMapper json =
            new com.fasterxml.jackson.databind.ObjectMapper().findAndRegisterModules();
    private final Path closing;
    private final NativeDirectoryLease lease;
    private final byte[] own;
    private final Instant start;
    private BasicFileAttributes original;

    CoverageEpoch(Path directory,NativeSettings settings,NativeDirectoryLease owner) throws IOException {
        marker=directory.resolve("coverage.open");
        gaps=directory.resolve("coverage.refusals");
        detailLimit=Math.min(settings.maxBytes(),(long)settings.maxFileBytes()*settings.maxPending());
        closing=directory.resolve("coverage.closing");
        lease=owner;
        start=Instant.now();
        own=("MBDC 2 open "+lease.id()+" "+start+" "+Delivery.generationInProcess()+" "
                +settings.master()+" "+settings.mapping()+" "+settings.authority()+"\n")
                .getBytes(StandardCharsets.US_ASCII);
        if (!Files.notExists(gaps,NOFOLLOW_LINKS)) {
            if (!Files.isRegularFile(gaps,NOFOLLOW_LINKS)) throw new IOException("Invalid coverage detail file");
            // A crash can leave a partial last line. Never append to a torn record.
            try (var input=FileChannel.open(gaps,READ,NOFOLLOW_LINKS)) {
                var last=ByteBuffer.allocate(1);
                detailFailed=input.size()==0 || input.size()>=detailLimit
                        || input.read(last,input.size()-1)!=1 || last.get(0)!=10;
            }
        }
        if (!Files.notExists(gaps,NOFOLLOW_LINKS)
                || !Files.notExists(marker,NOFOLLOW_LINKS) || !Files.notExists(closing,NOFOLLOW_LINKS)
                || !(lease.initializedHere() ? lease.matches(new byte[0]) : lease.matches(CLEAN))) {
            if (Files.exists(marker,NOFOLLOW_LINKS) && !Files.isRegularFile(marker,NOFOLLOW_LINKS))
                throw new IOException("Invalid native coverage marker");
            // An empty legacy lock or a clean witness paired with a foreign
            // marker cannot establish continuity. Preserve existing open witnesses.
            if (lease.matches(CLEAN) || lease.matches(new byte[0]))
                lease.record("MBDC 2 unresolved\n".getBytes(StandardCharsets.US_ASCII));
            return;
        }
        lease.record(own);
        try(var out=FileChannel.open(marker,CREATE_NEW,WRITE,NOFOLLOW_LINKS)){
            var buffer=ByteBuffer.wrap(own);
            while(buffer.hasRemaining()) out.write(buffer);
            out.force(true);
        }
        original=Files.readAttributes(marker,BasicFileAttributes.class,NOFOLLOW_LINKS);
    }
    boolean detailFailed() { return detailFailed; }

    // Supplement the pre-forced execution witness. A frame is a transport unit,
    // never an inferred count of trades. A torn/absent detail leaves the witness open.
    synchronized void record(NativeWire.Frame frame,String reason) {
        if (ended || !lease.valid() || detailFailed) { detailFailed=true; return; }
        try {
            var raw=java.util.Base64.getDecoder().decode(frame.payload());
            var item=json.createObjectNode();
            item.put("version",1).put("epoch",lease.id().toString()).put("reason",reason)
                    .put("detected",Instant.now().toString()).put("status","UNRESOLVED")
                    .put("receivedFrames",1).putNull("missingTicks").putNull("reconciledAt")
                    .putNull("recoverySource").put("originalFidelityProven",false)
                    .put("payloadSha256",NativeWire.digest(raw));
            item.set("capture",json.valueToTree(frame.capture()));
            var identities=item.putArray("members");
            var b=ByteBuffer.wrap(raw);
            boolean dhan=frame.capture().provider().equals("DHAN");
            int count=dhan ? Integer.MAX_VALUE : b.remaining()>=2 ? Short.toUnsignedInt(b.getShort()) : 0;
            for (int packet=0;packet<count && b.remaining()>=(dhan?8:2);packet++) {
                int length=dhan ? Short.toUnsignedInt(Short.reverseBytes(b.getShort(b.position()+1)))
                        : Short.toUnsignedInt(b.getShort());
                if (length<(dhan?8:4) || length>b.remaining()) break;
                int key=dhan ? Integer.reverseBytes(b.getInt(b.position()+4)) : b.getInt(b.position());
                var id=identities.addObject().put("packet",packet).put("security",Integer.toUnsignedLong(key));
                if (dhan) id.put("segment",Byte.toUnsignedInt(b.get(b.position()+3)));
                b.position(b.position()+length);
            }
            if (!alreadyRecorded(frame.capture(),item)) append(item);
        } catch (IOException | RuntimeException error) {
            detailFailed=true;
        }
    }
    // Only on refusal, under the directory lease and epoch monitor. Stream the
    // quota-bounded ledger so retries after restart need no resident identity set.
    private boolean alreadyRecorded(NativeWire.Capture capture,
                                    com.fasterxml.jackson.databind.node.ObjectNode item) throws IOException {
        if (Files.notExists(gaps,NOFOLLOW_LINKS)) return false;
        try (var input=Files.newInputStream(gaps,READ,NOFOLLOW_LINKS);
             var rows=json.readerFor(com.fasterxml.jackson.databind.JsonNode.class)
                     .<com.fasterxml.jackson.databind.JsonNode>readValues(input)) {
            while (rows.hasNextValue()) {
                var row=rows.nextValue();
                if (!row.hasNonNull("capture")) continue; // connection interval
                var prior=json.treeToValue(row.get("capture"),NativeWire.Capture.class);
                if (!prior.id(0,0).equals(capture.id(0,0))) continue;
                if (capture.equals(prior) && item.get("payloadSha256").equals(row.get("payloadSha256"))) return true;
                // Same delivery, conflicting evidence. Retain both without asserting
                // a second received frame or silently picking either representation.
                item.put("receivedFrames",0).put("identityConflict",true);
            }
        }
        return false;
    }

    synchronized void disconnect(String connection,String reason) {
        if (ended || !lease.valid() || detailFailed) { detailFailed=true; return; }
        try {
            append(json.createObjectNode().put("version",1).put("epoch",lease.id().toString())
                    .put("provider","DHAN")
                    .put("connection",NativeWire.digest(connection.getBytes(StandardCharsets.UTF_8)))
                    .put("captureGeneration",Delivery.generationInProcess().toString())
                    .put("reason",reason).put("detected",Instant.now().toString())
                    .put("status","UNRESOLVED").putNull("receivedFrames").putNull("missingTicks")
                    .putNull("recoverySource").putNull("reconciledAt").put("originalFidelityProven",false));
        } catch (IOException | RuntimeException error) {
            detailFailed=true;
        }
    }
    private void append(com.fasterxml.jackson.databind.JsonNode item) throws IOException {
        byte[] bytes=json.writeValueAsBytes(item);
        try(var out=FileChannel.open(gaps,CREATE,WRITE,APPEND,NOFOLLOW_LINKS)) {
            if (out.size()>detailLimit-bytes.length-1L) { detailFailed=true; return; }
            var body=ByteBuffer.allocate(bytes.length+1).put(bytes).put((byte)10).flip();
            while(body.hasRemaining())out.write(body);
            out.force(true);
        }
    }
    boolean inherited() { return original==null; }

    private boolean matches(Path p) throws IOException {
        if (!Files.isRegularFile(p,NOFOLLOW_LINKS)) return false;
        var now=Files.readAttributes(p,BasicFileAttributes.class,NOFOLLOW_LINKS);
        if (p.getFileSystem().supportedFileAttributeViews().contains("unix")
                && !Integer.valueOf(1).equals(Files.getAttribute(p,"unix:nlink",NOFOLLOW_LINKS))) return false;
        if (now.size()!=own.length || !Objects.equals(original.fileKey(),now.fileKey())
                || !original.lastModifiedTime().equals(now.lastModifiedTime())
                || !original.creationTime().equals(now.creationTime())) return false;
        try(var in=Files.newInputStream(p,NOFOLLOW_LINKS)){
            return java.util.Arrays.equals(own,in.readNBytes(own.length+1));
        }
    }

    synchronized boolean finish() throws IOException {
        ended=true;
        if (detailFailed || !Files.notExists(gaps,NOFOLLOW_LINKS)) return false;
        if (inherited() || Instant.now().isBefore(start) || !lease.matches(own)
                || !matches(marker) || !Files.notExists(closing,NOFOLLOW_LINKS)) return false;
        // Claim, then revalidate. A replacement at the public path survives.
        Files.move(marker,closing,StandardCopyOption.ATOMIC_MOVE);
        if (!matches(closing) || !Files.notExists(marker,NOFOLLOW_LINKS) || !lease.matches(own)) return false;
        Files.delete(closing);
        lease.record(CLEAN);
        return true;
    }
}
