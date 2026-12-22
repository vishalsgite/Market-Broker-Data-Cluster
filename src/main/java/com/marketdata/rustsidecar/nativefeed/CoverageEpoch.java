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
    private final Path closing;
    private final NativeDirectoryLease lease;
    private final byte[] own;
    private final Instant start;
    private BasicFileAttributes original;

    CoverageEpoch(Path directory,NativeSettings settings,NativeDirectoryLease owner) throws IOException {
        marker=directory.resolve("coverage.open");
        closing=directory.resolve("coverage.closing");
        lease=owner;
        start=Instant.now();
        own=("MBDC 2 open "+lease.id()+" "+start+" "+Delivery.generationInProcess()+" "
                +settings.master()+" "+settings.mapping()+" "+settings.authority()+"\n")
                .getBytes(StandardCharsets.US_ASCII);
        if (!Files.notExists(marker,NOFOLLOW_LINKS) || !Files.notExists(closing,NOFOLLOW_LINKS)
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

    boolean finish() throws IOException {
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
