package com.marketdata.dhan;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.rustsidecar.nativefeed.NativeDirectoryLease;
import com.marketdata.rustsidecar.nativefeed.NativeWire;
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;
import java.util.function.Consumer;

/**
 * Short-lived, locally forced bridge to the V61 transaction. One file per callback,
 * including all packet members. Its name commits to the complete bytes. A torn file
 * is visible even if the process dies during the first write. No retirement on error.
 */
final class DhanCustody implements AutoCloseable {
    record Batch(int format, long gateway, UUID master, java.time.LocalDate tradingDate,
                 String constituents, String topic, String wideTopic, List<DhanStore.Sample> entries) {
        Batch {
            if (format!=1 || gateway<=0 || master==null || tradingDate==null || entries.isEmpty())
                throw new IllegalArgumentException("Invalid Dhan receipt");
            entries=List.copyOf(entries);
        }
    }

    private final ObjectMapper json;
    private final Path directory;
    private final NativeDirectoryLease lease;
    private final long budget;
    private final SortedSet<Path> pending=new TreeSet<>();
    private long sequence;
    private long used;
    private volatile boolean blocked;
    private volatile long recovered;

    DhanCustody(Path directory, long budget, ObjectMapper json) throws IOException {
        if (budget<1) throw new IllegalArgumentException("Invalid Dhan receipt budget");
        this.json=json;
        this.budget=budget;
        this.directory=Files.createDirectories(directory).toRealPath();
        lease=new NativeDirectoryLease(this.directory);
        try (var files=Files.newDirectoryStream(this.directory)) {
            for (Path path:files) {
                var name=path.getFileName().toString();
                if (name.equals("native.lock")) continue;
                if (!name.matches("[0-9]{19}-[0-9a-f]{64}[.]receipt")
                        || !Files.isRegularFile(path,LinkOption.NOFOLLOW_LINKS))
                    throw new IOException("Unexpected entry in Dhan custody directory");
                sequence=Math.max(sequence,Long.parseLong(name.substring(0,19)));
                used=Math.addExact(used,Files.size(path));
                pending.add(path);
            }
        } catch (IOException | RuntimeException e) {
            lease.close();
            throw e;
        }
    }
    synchronized int pending() { return pending.size(); }
    synchronized boolean ready() { return lease.valid() && !blocked && pending.isEmpty(); }
    long recovered() { return recovered; }

    private synchronized Path seal(byte[] bytes) throws IOException {
        if (blocked || !lease.valid() || bytes.length>budget-used) throw new IOException("Dhan custody unavailable");
        sequence=Math.incrementExact(sequence);
        var name=String.format(Locale.ROOT,"%019d-%s.receipt",sequence,NativeWire.digest(bytes));
        var path=directory.resolve(name);
        try (var channel=FileChannel.open(path,StandardOpenOption.CREATE_NEW,StandardOpenOption.WRITE)) {
            var buffer=ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) channel.write(buffer);
            channel.force(true);
        }
        used+=bytes.length;
        return path;
    }

    private synchronized void retire(Path file,long size) throws IOException {
        if (!lease.valid()) throw new IOException("Custody lease lost");
        Files.delete(file);
        used-=size;
        pending.remove(file);
    }
    void deliver(Batch batch,Consumer<Batch> commit) {
        Path receipt=null;
        try {
            byte[] data=json.writeValueAsBytes(batch);
            receipt=seal(data);
            commit.accept(batch);
            retire(receipt,data.length);
        } catch (IOException | RuntimeException failure) {
            synchronized (this) {
                if (receipt!=null) pending.add(receipt);
                else blocked=true;
            }
            throw new IllegalStateException("Dhan custody incomplete",failure);
        }
    }

    // Called serially by the fenced roster installer before a new session.
    void recover(Consumer<Batch> commit) {
        List<Path> candidates;
        synchronized (this) { candidates=List.copyOf(pending); }
        for (var file:candidates) {
            try {
                if (!lease.valid() || !Files.isRegularFile(file,LinkOption.NOFOLLOW_LINKS)
                        || Files.size(file)>budget || Files.size(file)>Integer.MAX_VALUE)
                    throw new IOException("Unsafe Dhan receipt");
                byte[] bytes=Files.readAllBytes(file);
                if (!file.getFileName().toString().endsWith("-"+NativeWire.digest(bytes)+".receipt"))
                    throw new IOException("Damaged Dhan receipt");
                var batch=json.readValue(bytes,Batch.class);
                commit.accept(batch);
                retire(file,bytes.length);
                recovered++;
            } catch (IOException damaged) {
                blocked=true;
                // Retain the individual file for review. Other complete receipts remain recoverable.
            }
        }
        if (!ready()) throw new IllegalStateException("Dhan custody requires reconciliation");
    }

    @Override public synchronized void close() throws IOException { lease.close(); }
}
