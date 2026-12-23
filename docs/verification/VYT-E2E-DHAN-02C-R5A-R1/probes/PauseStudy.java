package com.marketdata.rustsidecar.nativefeed;

import com.sun.jdi.Bootstrap;
import com.sun.jdi.event.*;
import com.sun.jdi.request.EventRequest;
import java.io.*;
import java.nio.file.Files;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.concurrent.locks.LockSupport;
import static com.marketdata.rustsidecar.nativefeed.RecoveryProof.*;

/** Stop only a freshly launched isolated fixture at the first entry to the actual page reader. */
public final class PauseStudy {
    static final long PAUSE = 520_000_000L;

    static void child() throws Exception {
        var cfg = config(Files.createTempDirectory("pause-spool-"), false);
        try (var spool = new NativeSpool(cfg)) {
            spool.seal(List.of(capture(cfg, 2), capture(cfg, 3)));
            var worst = new AtomicLong();
            var running = new AtomicBoolean(true);
            var ready = new CountDownLatch(1);
            var clock = Thread.ofPlatform().daemon().start(() -> {
                long last = System.nanoTime();
                ready.countDown();
                do {
                    LockSupport.parkNanos(5_000_000L);
                    long now = System.nanoTime();
                    worst.accumulateAndGet(now - last, Math::max);
                    last = now;
                } while (running.get());
            });
            ready.await();
            var declined = new IOException("stop before IPC");
            try {
                spool.stepGroup(frames -> {throw declined;});
                throw new AssertionError("unexpected acknowledgement");
            } catch (IOException expected) {
                require(expected == declined);
            } finally {
                running.set(false);
                clock.join(5000);
            }
            require(spool.selectionNanos() >= PAUSE && spool.pending() == 2 && spool.acknowledgements() == 0);
            System.out.println("EFFECT " + spool.selectionNanos() + " " + worst.get() + " "
                    + spool.pending() + " " + spool.acknowledgements());
        }
        try (var restored = new NativeSpool(cfg)) {require(restored.pending() == 2);}
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {child(); return;}
        for (boolean all : List.of(false, true)) {
            var launcher = Bootstrap.virtualMachineManager().defaultConnector();
            var settings = launcher.defaultArguments();
            settings.get("options").setValue("@" + args[0] + " -Xmx384m -Duser.timezone=UTC");
            settings.get("main").setValue(PauseStudy.class.getName());
            var vm = launcher.launch(settings);
            var worker = vm.process();
            try {
                var manager = vm.eventRequestManager();
                var watch = manager.createClassPrepareRequest();
                watch.addClassFilter("com.marketdata.rustsidecar.nativefeed.NativeSpool");
                watch.setSuspendPolicy(EventRequest.SUSPEND_ALL);
                watch.enable();
                long held = 0;
                while (held == 0) {
                    var set = vm.eventQueue().remove(30000);
                    require(set != null);
                    for (var e : set) {
                        if (e instanceof ClassPrepareEvent prepared) {
                            watch.disable();
                            var methods = prepared.referenceType().methodsByName("read");
                            require(methods.size()==1);
                            var bp = manager.createBreakpointRequest(methods.getFirst().location());
                            bp.setSuspendPolicy(all ? EventRequest.SUSPEND_ALL : EventRequest.SUSPEND_EVENT_THREAD);
                            bp.addCountFilter(1);
                            bp.enable();
                        } else if (e instanceof BreakpointEvent) {
                            long t = System.nanoTime();
                            while ((held = System.nanoTime()-t) < PAUSE) LockSupport.parkNanos(PAUSE-held);
                        } else if (e instanceof VMDeathEvent || e instanceof VMDisconnectEvent) {
                            throw new AssertionError("no breakpoint");
                        }
                    }
                    set.resume();
                }
                require(worker.waitFor(30,TimeUnit.SECONDS) && worker.exitValue()==0);
                String effect = worker.inputReader().lines().filter(s -> s.startsWith("EFFECT ")).findFirst().orElseThrow();
                System.out.println("PAUSED " + (all ? "all" : "thread") + " " + held + " " + effect.substring(7));
            } finally {
                if (worker.isAlive()) worker.destroyForcibly().waitFor(10,TimeUnit.SECONDS);
            }
        }
    }
}
