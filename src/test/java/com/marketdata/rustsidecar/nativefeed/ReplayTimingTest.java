package com.marketdata.rustsidecar.nativefeed;

import com.marketdata.observability.metrics.PathTiming;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

import static com.marketdata.rustsidecar.nativefeed.OwnershipReviewTest.*;
import static org.junit.jupiter.api.Assertions.*;

class ReplayTimingTest {
    @TempDir Path directory;

    @Test void fileAndConfirmationIntervalsAreSeparateAndContainNoPayload() throws Exception {
        var settings = cfg(directory);
        Path jfr = directory.resolve("intervals.jfr");
        try (var recording = new Recording()) {
            recording.setMaxSize(8L << 20);
            recording.enable(PathTiming.class).withThreshold(Duration.ZERO);
            recording.start();
            try (var spool = new NativeSpool(settings)) {
                spool.seal(List.of(input(settings, 1), input(settings, 2)));
                assertEquals(2, spool.stepGroup(items -> items.stream().map(OwnershipReviewTest::ack).toList()));
                assertEquals(2, spool.verifiedReceipts());
                assertEquals(2, spool.retiredFrames());
                assertEquals(0, spool.pending());
            }
            recording.stop();
            recording.dump(jfr);
        }
        var names = new HashSet<String>();
        for (var event : RecordingFile.readAllEvents(jfr)) {
            if (!event.getEventType().getName().equals("mbdc.Path")) continue;
            var name = event.getString("step");
            names.add(name);
            assertNotNull(PathTiming.Step.valueOf(name));
            assertTrue(event.getLong("elapsedNs") >= 0);
            assertTrue(event.getFields().stream().noneMatch(field ->
                    field.getTypeName().equals("java.lang.String") && !field.getName().equals("step")));
        }
        assertTrue(names.containsAll(Set.of("FILE_CREATE", "FILE_WRITE", "FORCE", "WRITE_CLOSE", "RENAME",
                "SEAL_CHECK", "PREFIX", "READ_OPEN", "READ_SIZE", "READ_CONTENT", "READ_CLOSE",
                "DIGEST", "DECODE", "SELECT", "VALIDATE", "DELETE")), names.toString());
    }

    @Test void timedOutRetirementRetainsLeaseAndBothInputsUntilReplay() throws Exception {
        var settings = cfg(directory);
        var spool = new NativeSpool(settings);
        spool.seal(List.of(input(settings,1),input(settings,2)));
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        try (var worker = java.util.concurrent.Executors.newSingleThreadExecutor()) {
            var blocked = worker.submit(() -> assertThrows(IOException.class, () -> spool.stepGroup(items -> {
                entered.countDown();
                try {
                    if (!release.await(15, java.util.concurrent.TimeUnit.SECONDS)) throw new IOException("barrier");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException(interrupted);
                }
                throw new IOException("acknowledgement unavailable");
            })));
            try {
                assertTrue(entered.await(10,java.util.concurrent.TimeUnit.SECONDS));
                long start = System.nanoTime();
                var failure = assertThrows(IOException.class,spool::close);
                assertInstanceOf(java.util.concurrent.TimeoutException.class,failure.getCause());
                assertTrue(spool.holdsLease());
                assertEquals(2,spool.pending());
                assertThrows(java.nio.channels.OverlappingFileLockException.class, () -> new NativeSpool(settings));
                System.out.printf("FF01 native forced timeoutNs=%d pending=%d lease=%b%n",
                        System.nanoTime()-start,spool.pending(),spool.holdsLease());
            } finally {
                release.countDown();
            }
            blocked.get(10,java.util.concurrent.TimeUnit.SECONDS);
        } finally {
            spool.close();
        }
        assertFalse(spool.holdsLease());
        try (var recovered = new NativeSpool(settings)) {
            assertEquals(2,recovered.pending());
            assertEquals(2,recovered.stepGroup(items -> items.stream().map(OwnershipReviewTest::ack).toList()));
            assertEquals(0,recovered.pending());
            assertEquals(0,recovered.stepGroup(items -> fail("duplicate replay")));
        }
    }

    @Test void missingReadyFileCannotBeReplayedFromAdmissionMemory() throws Exception {
        var s = cfg(directory);
        try (var spool = new NativeSpool(s)) {
            spool.seal(List.of(input(s, 1), input(s, 2)));
            Path disk = readyFile();
            var parked = Files.move(disk, directory.resolve("unavailable"), StandardCopyOption.ATOMIC_MOVE);
            long size = spool.bytes();
            assertThrows(IOException.class, () -> spool.step(frame -> fail("missing evidence")));
            assertEquals(2, spool.pending());
            assertEquals(0, spool.quarantineCount());
            assertEquals(size, spool.bytes());
            Files.move(parked, disk, StandardCopyOption.ATOMIC_MOVE);
            assertTrue(spool.step(OwnershipReviewTest::ack));
            assertEquals(0, spool.bytes());
        }
    }

    @Test void mutationAfterFirstReadIsDetectedBeforePhysicalRetry() throws Exception {
        var s = cfg(directory);
        var sends = new AtomicInteger();
        try (var spool = new NativeSpool(s)) {
            spool.seal(List.of(input(s, 1), input(s, 2)));
            assertThrows(IOException.class, () -> spool.stepGroup(items -> {
                sends.incrementAndGet();
                throw new IOException("unknown publication");
            }));
            var file = readyFile();
            byte[] contents = Files.readAllBytes(file);
            contents[contents.length-1] ^= 1;
            Files.write(file, contents);
            assertThrows(IOException.class, () -> spool.stepGroup(items -> {
                sends.incrementAndGet();
                return List.of();
            }));
            assertEquals(1, sends.get());
            assertEquals(1, spool.quarantineCount());
            assertEquals(0, spool.acknowledgements());
            assertEquals(contents.length, spool.bytes());
        }
        try (var recovered = new NativeSpool(s)) {
            assertEquals(1, recovered.quarantineCount());
            assertFalse(recovered.step(frame -> fail("quarantined bytes")));
        }
    }

    private Path readyFile() throws IOException {
        try (var paths = Files.list(directory)) {
            return paths.filter(p -> p.toString().endsWith(".ready")).findFirst().orElseThrow();
        }
    }
}
