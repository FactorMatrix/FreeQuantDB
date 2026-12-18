package org.freequantdb.core.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.PrintStream;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** Foreground native owner for explicit seeding or saved subscription schedules. */
@Service
public final class ResidentService {
    private final LocalRuntime runtime;
    private final ObjectMapper json;
    private final ForegroundTransfer transfers;

    public ResidentService(LocalRuntime runtime, ObjectMapper json, ForegroundTransfer transfers) {
        this.transfers = transfers;
        this.runtime = runtime;
        this.json = json;
    }

    public void run(String[] args, PrintStream output) throws IOException, InterruptedException {
        if ((args.length != 2 && args.length != 4) || !"run".equals(args[1])
                || args.length == 4 && !Set.of("-d","--data-dir").contains(args[2]))
            throw new IllegalArgumentException("Usage: provider|service run [-d DIRECTORY]");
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
            boolean scheduled = "service".equals(args[0]);
            try (var engine = transfers.new Engine(root)) {
                var subscription = Map.<String,Object>of("root",root.path(),"scheduler",engine.scheduler,
                        "default_source",root.defaultSource());
                if (scheduled) runtime.call("subscriptions.owner_activate",subscription);
                try {
                    runOwner(root,engine,scheduled ? subscription : null,stop,output);
                } finally {
                    if (scheduled) runtime.call("subscriptions.owner_close",subscription);
                }
            }
        } finally {
            done.countDown();
            try { Runtime.getRuntime().removeShutdownHook(shutdown); }
            catch (IllegalStateException alreadyStopping) { /* signal handler is already running */ }
        }
    }

    @SuppressWarnings("unchecked")
    private void runOwner(LocalRuntime.Root root, ForegroundTransfer.Engine engine,
                          Map<String,Object> subscription, CountDownLatch stop, PrintStream output)
            throws IOException, InterruptedException {
        boolean manual = subscription == null;
        boolean seed = manual || Boolean.TRUE.equals(engine.settings.get("auto_seed"));
        long started = System.nanoTime(), nextScan = started, nextSchedule = started;
        Map<String,Object> inventory = null;
        boolean reported = false;
        try {
            while (stop.getCount() != 0) {
                root.path();
                long now = System.nanoTime();
                if (!manual && now >= nextSchedule) {
                    var scheduled = runtime.<Map<String,Object>>call("subscriptions.owner_tick",subscription);
                    engine.authorize((List<String>)scheduled.get("queued"),false);
                    engine.authorize((List<String>)scheduled.get("resume"),true);
                    nextSchedule = now + TimeUnit.SECONDS.toNanos(1);
                }
                if (seed && inventory == null) engine.session();
                var state = engine.tick();
                if (engine.retireCompleted()) nextScan = now;
                if (seed) {
                    if (now >= nextScan) {
                        var snapshot = root.scanSeeds(engine.settings);
                        if (inventory != null) release(inventory);
                        inventory = snapshot;
                        nextScan = now + TimeUnit.SECONDS.toNanos(30);
                    }
                    if (manual && !((Map<?,?>)state.get("errors")).isEmpty())
                        throw new IOException("Native provider reported a storage or transfer failure");
                    Map<String,Object> reconciliation = root.storage("seeding.reconcile_inventory", Map.of(
                            "root",root.path(),"session",engine.session(),"snapshot",inventory.get("snapshot"),
                            "verifying",List.of(),"authorized",engine.ids(),"blocked",List.of(),"automatic",!manual));
                    if (!((Map<?,?>)reconciliation.get("issues")).isEmpty())
                        throw new IOException("Could not load verified seed inventory");
                    if (!reported) {
                        if (!Boolean.TRUE.equals(state.get("listening")) || ((Number)state.get("listen_port")).intValue() < 1) {
                            if (now-started > TimeUnit.SECONDS.toNanos(10))
                                throw new IOException("Cannot bind native BT listener");
                        } else if (!Boolean.TRUE.equals(reconciliation.get("pending"))) {
                            output.println(json.writeValueAsString(Map.of("listen_port",state.get("listen_port"),
                                    "eligible",inventory.get("eligible"),"excluded",((List<?>)inventory.get("issues")).size())));
                            output.flush();
                            reported = true;
                        }
                    }
                } else if (!reported) {
                    output.println(json.writeValueAsString(Map.of("status","running","auto_seed",false)));
                    output.flush();
                    reported = true;
                }
                if (stop.await(200,TimeUnit.MILLISECONDS)) return;
            }
        } finally {
            if (inventory != null) release(inventory);
        }
    }

    private void release(Map<String,Object> inventory) {
        runtime.call("seeding.release_inventory",Map.of("snapshot",inventory.get("snapshot")));
    }
}
