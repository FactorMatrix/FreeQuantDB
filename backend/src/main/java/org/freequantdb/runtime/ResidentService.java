package org.freequantdb.core.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.nio.charset.StandardCharsets;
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
                try (var http = scheduled ? new ResidentHttp(root, engine, stop) : null) {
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
                synchronized (engine) {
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
    /** Standalone authenticated listener; unsupported legacy actions fail explicitly. */
    private final class ResidentHttp implements AutoCloseable {
        private final HttpServer server;
        private final Path registration;
        private final String token = UUID.randomUUID().toString() + UUID.randomUUID();
        ResidentHttp(LocalRuntime.Root root, ForegroundTransfer.Engine engine, CountDownLatch stop) throws IOException {
            int port = Integer.parseInt(System.getenv().getOrDefault("FQDB_WEB_PORT","8787"));
            boolean container = "1".equals(System.getenv("FQDB_CONTAINER"));
            server = HttpServer.create(new InetSocketAddress(container ? "0.0.0.0" : "127.0.0.1",port),32);
            server.createContext("/", exchange -> {
                try (exchange) {
                    String route = exchange.getRequestURI().getPath();
                    String auth = exchange.getRequestHeaders().getFirst("Authorization");
                    boolean authenticated = auth != null && MessageDigest.isEqual(
                            auth.getBytes(StandardCharsets.UTF_8),("Bearer " + token).getBytes(StandardCharsets.UTF_8));
                    if (exchange.getRequestMethod().equals("GET") && (route.equals("/") || route.startsWith("/static/"))) {
                        String asset = route.equals("/") ? "index.html" : route.substring(8);
                        if (!asset.matches("[a-zA-Z0-9_./-]+") || asset.contains("..")) {
                            exchange.sendResponseHeaders(404,-1); return;
                        }
                        try (var input = ResidentService.class.getResourceAsStream("/workbench/" + asset)) {
                            if (input == null) { exchange.sendResponseHeaders(404,-1); return; }
                            String type = asset.endsWith(".html") ? "text/html; charset=utf-8" :
                                    asset.endsWith(".js") ? "text/javascript; charset=utf-8" :
                                    asset.endsWith(".css") ? "text/css; charset=utf-8" :
                                    asset.endsWith(".svg") ? "image/svg+xml" :
                                    asset.endsWith(".png") ? "image/png" : "application/octet-stream";
                            exchange.getResponseHeaders().set("Content-Type",type);
                            exchange.getResponseHeaders().set("X-Content-Type-Options","nosniff");
                            byte[] bytes = input.readAllBytes();
                            exchange.sendResponseHeaders(200,bytes.length);
                            exchange.getResponseBody().write(bytes);
                            return;
                        }
                    }
                    Object body;
                    int status = 200;
                    if (route.equals("/healthz") && exchange.getRequestMethod().equals("GET")) {
                        body = Map.of("status","running");
                    } else if (!authenticated) {
                        status = 401; body = Map.of("error","Service token required");
                    } else if (exchange.getRequestMethod().equals("GET")) {
                        switch (route) {
                            case "/api/health", "/api/status" -> body = Map.of("data_dir",root.path(),"status","running","service_running",true);
                            case "/api/console/tasks" -> body = Map.of("tasks",root.storage("storage.task_list",Map.of()));
                            case "/api/reports" -> body = root.storage("storage.reports",Map.of());
                            case "/api/logs" -> body = runtime.call("worker.logs",Map.of("root",root.path(),"foreground",true));
                            default -> { status = 501; body = Map.of("error","Route not migrated"); }
                        }
                    } else if (exchange.getRequestMethod().equals("POST") && route.equals("/api/action/shutdown")) {
                        body = Map.of("status","stopping"); stop.countDown();
                    } else if (exchange.getRequestMethod().equals("POST") && route.startsWith("/api/action/")) {
                        var request = json.readValue(exchange.getRequestBody(), new com.fasterxml.jackson.core.type.TypeReference<Map<String,Object>>() {});
                        try {
                            synchronized (engine) {
                                body = action(root,engine,route.substring(12),request);
                            }
                        } catch (IllegalArgumentException failure) {
                            status = 400; body = Map.of("error",String.valueOf(failure.getMessage()));
                        }
                    } else {
                        status = 501; body = Map.of("error","Action not migrated");
                    }
                    byte[] bytes = json.writeValueAsBytes(body);
                    exchange.getResponseHeaders().set("Content-Type","application/json");
                    exchange.sendResponseHeaders(status,bytes.length);
                    exchange.getResponseBody().write(bytes);
                }
            });
            registration = Path.of(root.path(),".state/state/service.json");
            server.start();
            try {
                Path tmp = Files.createTempFile(registration.getParent(),".service-",".tmp");
                try {
                    if (Files.getFileStore(tmp).supportsFileAttributeView("posix"))
                        Files.setPosixFilePermissions(tmp,java.nio.file.attribute.PosixFilePermissions.fromString("rw-------"));
                    Files.write(tmp,json.writeValueAsBytes(Map.of("url","http://127.0.0.1:"+server.getAddress().getPort(),
                            "pid",ProcessHandle.current().pid(),"token",token)));
                    Files.move(tmp,registration,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
                } finally { Files.deleteIfExists(tmp); }
            } catch (IOException | RuntimeException failure) {
                server.stop(0); throw failure;
            }
        }
        @SuppressWarnings("unchecked")
        private Object action(LocalRuntime.Root root, ForegroundTransfer.Engine engine, String name, Map<String,Object> body) {
            var args = new HashMap<String,Object>();
            args.put("root",root.path());
            args.put("primary",root.primary());
            args.put("default_source",root.defaultSource());
            args.put("scheduler",engine.scheduler);
            args.put("authorized",engine.ids());
            args.put("body",body);
            switch (name) {
                case "sync", "download_package", "sdk_download" -> {
                    var result = (Map<String,Object>)runtime.await(name.equals("sdk_download") ? "sdk.enqueue" : "catalog.enqueue",args).get("value");
                    engine.authorize((List<String>)result.get("task_ids"),true);
                    return result;
                }
                case "subscribe" -> {
                    return runtime.<Map<String,Object>>call("subscriptions.owner_subscribe",args).get("result");
                }
                case "plan" -> { return runtime.await("catalog.plan",args).get("value"); }
                case "update" -> { return root.refresh(body.get("source")); }
                case "task" -> {
                    if (!Set.of("resume","retry").contains(body.get("operation")))
                        throw new IllegalArgumentException("Task operation not migrated");
                    Object raw = body.get("ids");
                    if (!(raw instanceof List<?> ids) || ids.isEmpty() || ids.stream().anyMatch(id -> !(id instanceof String)))
                        throw new IllegalArgumentException("Expected task ids");
                    engine.authorize((List<String>)ids,true);
                    return Map.of("task_ids",ids);
                }
                default -> throw new IllegalArgumentException("Action not migrated: " + name);
            }
        }

        @Override public void close() throws IOException {
            server.stop(1);
            Files.deleteIfExists(registration);
        }
    }

}
