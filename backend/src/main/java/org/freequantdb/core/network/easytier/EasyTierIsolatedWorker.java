package org.freequantdb.core.network.easytier;

import jakarta.annotation.PreDestroy;
import org.freequantdb.core.gateway.NativeBridge;
import org.freequantdb.core.jobs.AsyncOperations;
import org.freequantdb.core.management.ManagementDomain;
import org.freequantdb.core.management.NetworkManagement;
import org.freequantdb.core.storage.TaskStorage;
import org.freequantdb.core.storage.WorkerRoot;
import org.freequantdb.core.torrent.TorrentSessions;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Runs inside the unprivileged network namespace. Only the parent pipe can enable peers. */
@Service
final class EasyTierIsolatedWorker implements ManagementDomain {
    private final TorrentSessions torrents;
    private final TaskStorage tasks;
    private final NetworkManagement networks;
    private final AsyncOperations jobs;
    private final NativeBridge bridge;
    private final ExecutorService io = Executors.newSingleThreadExecutor();
    private final Map<String, Worker> workers = new ConcurrentHashMap<>();

    EasyTierIsolatedWorker(TorrentSessions torrents, TaskStorage tasks, NetworkManagement networks,
                           AsyncOperations jobs, NativeBridge bridge) {
        this.torrents = torrents;
        this.tasks = tasks;
        this.networks = networks;
        this.jobs = jobs;
        this.bridge = bridge;
    }

    @Override public Set<String> operations() {
        return Set.of("easytier.worker_attach", "easytier.worker_enable", "easytier.worker_step", "easytier.worker_close");
    }

    @Override public Object handle(String operation, Map<String, Object> args) {
        String session = (String) args.get("session");
        if (operation.equals("easytier.worker_attach")) {
            var worker = new Worker(session, args);
            if (workers.putIfAbsent(session, worker) != null) throw new IllegalArgumentException("EasyTier worker already bound");
            return worker.ready;
        }
        if (operation.equals("easytier.worker_close")) {
            workers.remove(session);
            return true;
        }
        var worker = workers.get(session);
        if (worker == null) throw new IllegalArgumentException("No bound EasyTier worker");
        if (operation.equals("easytier.worker_enable"))
            return jobs.submit(io, () -> worker.enable(args.get("peer")));
        if (args.get("command") != null)
            return jobs.submit(io, () -> worker.step(args));
        // No peer changes means no callbacks and no asynchronous job.
        return worker.step(args);
    }

    @PreDestroy void close() {
        io.shutdownNow();
        workers.clear();
    }

    private final class Worker {
        final String session;
        final String callback;
        final WorkerRoot root;
        final Map<?, ?> options;
        final Map<String, Object> ready;
        final Set<Object> pending = new LinkedHashSet<>();
        boolean enabled;

        Worker(String session, Map<String, Object> args) {
            this.session = session;
            callback = (String) args.get("callback");
            root = new WorkerRoot(Path.of((String) args.get("root")));
            options = (Map<?, ?>) args.get("options");
            ready = listener();
            if (!ready.get("ip").equals(options.get("virtual_ip"))) throw new IllegalArgumentException("EasyTier BT worker bound an unexpected address");
            if (Boolean.TRUE.equals(options.get("public")))
                torrents.handle("bt.session.apply", Map.of("session", session, "settings", Map.of("enable_ip_notifier", false)));
        }

        Map<String, Object> listener() {
            var info = (Map<?, ?>) torrents.handle("bt.session.listener", Map.of("session", session));
            if (!(info.get("overlay_endpoint") instanceof List<?> address) || address.size() != 2)
                throw new IllegalArgumentException("EasyTier BT worker has no confirmed overlay listener");
            return Map.of("ip", address.get(0), "port", address.get(1), "listener_pid", info.get("pid"));
        }

        Object call(String action, Object value) {
            try {
                var reply = bridge.invoke("job.execute", Map.of("callback", callback, "action", action, "value", value));
                if (reply.status() == 200) return reply.value();
                throw new IllegalArgumentException(reply.value() instanceof Map<?, ?> error
                        ? String.valueOf(error.get("error")) : "EasyTier worker operation failed");
            } catch (IOException error) {
                throw new IllegalArgumentException("EasyTier worker command pipe closed", error);
            }
        }

        synchronized Map<String, Object> enable(Object peer) {
            if (enabled) throw new IllegalArgumentException("EasyTier worker already authorized");
            root.checked();
            Object nodes = List.of();
            if (peer instanceof Map<?, ?> endpoint && !endpoint.isEmpty())
                nodes = change(nodes, "set", endpoint.get("ip"), endpoint.get("port"));
            call("set_peers", nodes);
            if (options.get("catalog") != null) call("import", options.get("catalog"));
            call("start", Map.of());
            call("seed", Map.of());
            call("auto_seed", Map.of());
            if (options.get("package") != null)
                pending.addAll((List<?>) ((Map<?, ?>) call("download", options.get("package"))).get("task_ids"));
            enabled = true;
            return Map.of();
        }

        Object change(Object nodes, String action, Object address, Object port) {
            String ip = EasyTierIsolation.format(EasyTierIsolation.number(address));
            int value = EasyTierProcess.port(port);
            var item = Map.of("ip", ip, "port", value, "note", "", "enabled", true);
            return networks.handle("network.nodes", Map.of("current", nodes, "action", action, "item", item));
        }

        synchronized Map<String, Object> step(Map<String, Object> args) {
            if (!enabled || !Boolean.TRUE.equals(args.get("running")) || !ready.equals(listener()))
                throw new IllegalArgumentException("EasyTier BT worker lost its listener or storage");
            Path database = root.checked().resolve(".state/state/index.sqlite3");
            if (args.get("command") instanceof Map<?, ?> changes) {
                Object nodes = call("peers", Map.of());
                for (String direction : List.of("remove", "add")) {
                    for (Object raw : (List<?>) changes.get(direction)) {
                        var peer = (List<?>) raw;
                        nodes = change(nodes, direction.equals("add") ? "set" : "remove", peer.get(0), peer.get(1));
                    }
                }
                call("set_peers", nodes);
            }
            if (pending.isEmpty()) return Map.of("events", List.of());
            var rows = (List<?>) tasks.handle("storage.task_by_ids", Map.of("path", database.toString(), "ids", List.copyOf(pending)));
            if (rows.size() != pending.size()) throw new IllegalArgumentException("Unknown EasyTier download task");
            return events(rows, pending);
        }
    }

    static Map<String, Object> events(List<?> rows, Set<Object> pending) {
        var events = new ArrayList<>();
        for (Object row : rows) {
            var task = (Map<?, ?>) row;
            Object status = task.get("status");
            if (!Set.of("complete", "failed", "paused", "cancelled").contains(status)) continue;
            var event = new LinkedHashMap<String, Object>();
            event.put("info_hash", task.get("id"));
            for (String name : List.of("status", "reason", "metrics")) event.put(name, task.get(name));
            events.add(event);
            if (!"complete".equals(status)) return Map.of("events", events, "error", "EasyTier download did not complete");
            pending.remove(task.get("id"));
        }
        return Map.of("events", events);
    }
}
