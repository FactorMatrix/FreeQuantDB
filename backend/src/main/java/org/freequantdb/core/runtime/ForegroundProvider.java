package org.freequantdb.core.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.PrintStream;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** Explicit foreground provider. Only locally verified inventory is eligible for native sharing. */
@Service
public final class ForegroundProvider {
    private final LocalRuntime runtime;
    private final ObjectMapper json;

    public ForegroundProvider(LocalRuntime runtime, ObjectMapper json) {
        this.runtime = runtime;
        this.json = json;
    }

    public void run(String[] args, PrintStream output) throws IOException, InterruptedException {
        if ((args.length != 2 && args.length != 4) || !"run".equals(args[1])
                || args.length == 4 && !Set.of("-d","--data-dir").contains(args[2]))
            throw new IllegalArgumentException("Usage: provider run [-d DIRECTORY]");
        var root = runtime.open(args.length == 4 ? args[3] : null,null);
        var stop = new CountDownLatch(1);
        var done = new CountDownLatch(1);
        var shutdown = new Thread(() -> {
            stop.countDown();
            try { done.await(15, TimeUnit.SECONDS); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }, "fqdb-provider-stop");
        Runtime.getRuntime().addShutdownHook(shutdown);
        try (var lock = root.lock()) {
            var settings = root.settings();
            String session = root.openSession(settings);
            try { share(root,session,settings,stop,output); }
            finally { runtime.call("bt.session.close",Map.of("session",session)); }
        } finally {
            done.countDown();
            try { Runtime.getRuntime().removeShutdownHook(shutdown); }
            catch (IllegalStateException alreadyStopping) { /* signal handler is already running */ }
        }
    }

    private void share(LocalRuntime.Root root, String session, Map<String,Object> settings,
                       CountDownLatch stop, PrintStream output) throws IOException, InterruptedException {
        var options = Map.<String,Object>of("session",session,"include_downloads",false);
        long started = System.nanoTime();
        boolean reported = false;
        while (stop.getCount() != 0) {
            var inventory = root.scanSeeds(settings);
            var snapshot = inventory.get("snapshot");
            try {
                long scanned = System.nanoTime();
                do {
                    Map<String,Object> state = runtime.call("bt.session.poll",options);
                    if (!((Map<?,?>)state.get("errors")).isEmpty())
                        throw new IOException("Native provider reported a storage or transfer failure");
                    Map<String,Object> reconciliation = root.storage("seeding.reconcile_inventory", Map.of(
                            "root",root.path(),"session",session,"snapshot",snapshot,"verifying",List.of(),
                            "authorized",List.of(),"blocked",List.of(),"automatic",false));
                    if (!((Map<?,?>)reconciliation.get("issues")).isEmpty())
                        throw new IOException("Could not load verified seed inventory");
                    if (!reported) {
                        if (!Boolean.TRUE.equals(state.get("listening")) || ((Number)state.get("listen_port")).intValue() < 1) {
                            if (System.nanoTime()-started > TimeUnit.SECONDS.toNanos(10))
                                throw new IOException("Cannot bind native BT listener");
                        } else if (!Boolean.TRUE.equals(reconciliation.get("pending"))) {
                            output.println(json.writeValueAsString(Map.of("listen_port", state.get("listen_port"),
                                    "eligible",inventory.get("eligible"),"excluded",((List<?>)inventory.get("issues")).size())));
                            output.flush();
                            reported = true;
                        }
                    }
                    if (stop.await(250,TimeUnit.MILLISECONDS)) return;
                } while (System.nanoTime()-scanned < TimeUnit.SECONDS.toNanos(30));
            } finally { runtime.call("seeding.release_inventory",Map.of("snapshot",snapshot)); }
        }
    }
}
