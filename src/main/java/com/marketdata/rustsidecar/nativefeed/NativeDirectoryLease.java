package com.marketdata.rustsidecar.nativefeed;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Arrays;
import java.util.UUID;
import javax.management.*;

import static java.nio.file.StandardOpenOption.*;

/**
 * One channel per lock inode. The platform server provides an atomic JVM-wide
 * namespace even when independent Spring contexts use separate class loaders.
 * Only a digest and an opaque registration ID are exposed, with no operations.
 */
public final class NativeDirectoryLease implements AutoCloseable {
    public interface RegistrationMBean { String getId(); }

    private final ObjectName name;
    private final String token=UUID.randomUUID().toString();
    private final MBeanServer registry=ManagementFactory.getPlatformMBeanServer();
    private final FileChannel channel;
    private final FileLock lock;
    private final boolean fresh;
    private boolean released;

    public NativeDirectoryLease(Path directory) throws IOException {
        Path path=directory.resolve("native.lock");
        // Reserve the directory before even creating the lock file. Closing
        // an auxiliary CREATE_NEW channel can also drop a racing owner's lock.
        Object key=Files.readAttributes(directory,BasicFileAttributes.class).fileKey();
        String identity=key==null ? directory.toString() : key.toString();
        String digest=NativeWire.digest(identity.getBytes(StandardCharsets.UTF_8));
        try {
            name=new ObjectName("com.marketdata.nativefeed:type=LocalOwner,key="+digest);
            RegistrationMBean registration=()->token;
            registry.registerMBean(new StandardMBean(registration,RegistrationMBean.class),name);
        } catch (InstanceAlreadyExistsException collision) {
            throw new OverlappingFileLockException();
        } catch (JMException failure) {
            throw new IOException("Native ownership registry unavailable",failure);
        }

        FileChannel opened=null;
        try {
            boolean created;
            try {
                opened=FileChannel.open(path,CREATE_NEW,READ,WRITE,LinkOption.NOFOLLOW_LINKS);
                created=true;
            } catch (FileAlreadyExistsException existing) {
                if (!Files.isRegularFile(path,LinkOption.NOFOLLOW_LINKS)
                        || (path.getFileSystem().supportedFileAttributeViews().contains("unix")
                        && !Integer.valueOf(1).equals(Files.getAttribute(path,"unix:nlink",LinkOption.NOFOLLOW_LINKS))))
                    throw new IOException("Invalid native lock entry");
                opened=FileChannel.open(path,READ,WRITE,LinkOption.NOFOLLOW_LINKS);
                created=false;
            }
            fresh=created;
            channel=opened;
            lock=channel.tryLock();
            if (lock==null) throw new IOException("Native spool already owned");
        } catch (IOException | RuntimeException | Error failure) {
            if (opened!=null) opened.close();
            unregister();
            throw failure;
        }
    }

    private void unregister() throws IOException {
        try {
            if (!token.equals(registry.getAttribute(name,"Id")))
                throw new IOException("Native owner registration changed");
            registry.unregisterMBean(name);
        } catch (JMException failure) {
            throw new IOException("Native owner release unresolved",failure);
        }
    }

    String id() { return token; }
    public boolean valid() { return lock.isValid() && channel.isOpen(); }

    // The witness is accessed exclusively through the already locked channel.
    // Never open a second channel, even to inspect or clear a previous witness.
    boolean matches(byte[] expected) throws IOException {
        if (!valid() || channel.size()!=expected.length) return false;
        var buffer=ByteBuffer.allocate(expected.length);
        channel.position(0);
        while (buffer.hasRemaining()) if (channel.read(buffer)<=0) return false;
        return Arrays.equals(buffer.array(),expected);
    }

    boolean initializedHere() { return fresh; }

    void record(byte[] state) throws IOException {
        if (!valid()) throw new IOException("Native owner no longer valid");
        channel.truncate(0);
        var buffer=ByteBuffer.wrap(state);
        while (buffer.hasRemaining()) channel.write(buffer);
        channel.force(true);
    }

    @Override public synchronized void close() throws IOException {
        if (released) return;
        released=true;
        // Closing the one dedicated channel releases its OS lock. Do not
        // unregister while the OS-level close could still affect a successor.
        channel.close();
        unregister();
    }
}
