package org.freequantdb.core.management;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.freequantdb.core.catalog.CalendarCatalog;
import org.springframework.beans.factory.ObjectProvider;
import org.freequantdb.core.catalog.CatalogSources;
import org.freequantdb.core.gateway.NativeBridge;
import org.freequantdb.core.storage.JobStorage;
import org.freequantdb.core.storage.TransferStaging;
import org.freequantdb.core.storage.WorkerRoot;
import java.nio.file.Path;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Own bounded job scheduling; unfinished file operations are invoked through the private bridge. */
@Service
public class JobScheduler implements ManagementDomain {
    private final Map<String, Scheduler> schedulers = new ConcurrentHashMap<>();
    private final JobStorage storage;
    private final JobManagement policy;
    private final NativeBridge bridge;
    private final ObjectMapper mapper;
    private final CalendarCatalog calendars;
    private final TransferStaging staging;
    private final ObjectProvider<CatalogSources> sources;
    private final ObjectProvider<SubscriptionOwner> subscriptions;

    public JobScheduler(JobStorage storage, JobManagement policy, NativeBridge bridge, ObjectMapper mapper,
                        CalendarCatalog calendars, TransferStaging staging,
                        ObjectProvider<CatalogSources> sources, ObjectProvider<SubscriptionOwner> subscriptions) {
        this.subscriptions = subscriptions;
        this.sources = sources;
        this.storage = storage; this.policy = policy; this.bridge = bridge; this.mapper = mapper;
        this.calendars = calendars;
        this.staging = staging;
    }

    @Override
    public Set<String> operations() {
        return Set.of("jobs.scheduler_open", "jobs.scheduler_submit", "jobs.scheduler_tick", "jobs.scheduler_work",
                "jobs.scheduler_get", "jobs.scheduler_list", "jobs.scheduler_set", "jobs.scheduler_finish", "jobs.scheduler_close");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        if (operation.equals("jobs.scheduler_open")) {
            if (!(args.get("path") instanceof String path) || !(args.get("callback") instanceof String callback))
                throw new IllegalArgumentException("Invalid job scheduler configuration");
            storage.handle("job.initialize", Map.of("path", path));
            var scheduler = schedulers.computeIfAbsent(callback, ignored -> new Scheduler(path, callback, Boolean.TRUE.equals(args.get("standalone")), args.get("root") instanceof String value ? new WorkerRoot(Path.of(value)) : null,
                    args.get("inflight") instanceof List<?> values ? values : List.of(), Boolean.TRUE.equals(args.get("closed"))));
            scheduler.tick();
            return Map.of("id", callback);
        }
        var scheduler = schedulers.get(args.get("scheduler"));
        if (scheduler == null) throw new IllegalArgumentException("Job scheduler is unavailable; restart the service");
        return switch (operation) {
            case "jobs.scheduler_submit" -> scheduler.submit(args);
            case "jobs.scheduler_tick" -> { scheduler.tick(); yield true; }
            case "jobs.scheduler_work" -> scheduler.hasWork(args);
            case "jobs.scheduler_get" -> scheduler.get(args.get("id"));
            case "jobs.scheduler_list" -> scheduler.list();
            case "jobs.scheduler_set" -> scheduler.set(args.get("id"), map(args.get("values")));
            case "jobs.scheduler_finish" -> scheduler.finish(args);
            case "jobs.scheduler_close" -> {
                var result = scheduler.close();
                if (scheduler.standalone && Boolean.TRUE.equals(((Map<?,?>)result).get("closed")))
                    schedulers.remove(scheduler.callback, scheduler);
                yield result;
            }
            default -> throw new IllegalArgumentException("Unknown job scheduler operation");
        };
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(Object value) {
        if (!(value instanceof Map<?, ?>)) throw new IllegalArgumentException("Invalid job parameters");
        return (Map<String, Object>) value;
    }

    private final class Scheduler {
        private final String path;
        private final String callback;
        private final boolean standalone;
        private final WorkerRoot root;
        private final ExecutorService pool = Executors.newFixedThreadPool(2);
        private final Set<String> authorized = new HashSet<>();
        private final Map<String, String> active = new LinkedHashMap<>();
        private boolean closed;
        private boolean forgotten;

        @SuppressWarnings("unchecked")
        Scheduler(String path, String callback, boolean standalone, WorkerRoot root, List<?> inflight, boolean closed) {
            this.root = root;
            this.standalone = standalone;
            if (root != null) root.requireDatabase(Path.of(path));
            this.path = path; this.callback = callback;
            var rows = (List<Map<String, Object>>) call("owner_jobs", Map.of("owner", callback));
            var recover = new ArrayList<String>();
            for (var row : rows) {
                String id = (String) row.get("id"), kind = (String) row.get("kind");
                boolean running = "running".equals(row.get("status"));
                if (running && !inflight.contains(id)) {
                    if (root == null || !"transfer_prepare".equals(kind) || closed) continue;
                    var task = (Map<String, Object>) call("get", Map.of("id", id));
                    if (dailyPreparation(task) == null) continue;
                    recover.add(id);
                }
                authorized.add(id);
                if (running) active.put(id, kind);
            }
            this.closed = closed;
            if (closed) pool.shutdown();
            else recover.forEach(id -> pool.submit(() -> execute(id, true)));
        }

        private Map<String, Object> dailyPreparation(Map<String, Object> job) {
            if (root == null || !"transfer_prepare".equals(job.get("kind"))) return null;
            var args = map(job.get("args"));
            var entry = map(args.get("entry"));
            // A standalone JVM stages the exact published bytes for every period.
            // Reconstructing archives locally requires the canonical PyArrow writer.
            return standalone || "day".equals(entry.getOrDefault("period_kind", "day")) ? entry : null;
        }

        private Object call(String op, Map<String, Object> args) {
            if (root != null) root.checked();
            var request = new LinkedHashMap<>(args);
            request.put("path", path);
            return storage.handle("job." + op, request);
        }

        @SuppressWarnings("unchecked")
        synchronized Object submit(Map<String, Object> args) {
            var job = (Map<String, Object>) policy.handle("jobs.submit", Map.of("closed", closed));
            String id = (String) job.get("job_id");
            var request = new LinkedHashMap<String, Object>();
            request.put("id", id); request.put("kind", args.get("kind")); request.put("args", args.get("args"));
            request.put("owner", callback);
            call("create", request);
            authorized.add(id);
            tick();
            return job;
        }

        @SuppressWarnings("unchecked")
        synchronized void tick() {
            int slots = 2 - active.size();
            if (closed || slots <= 0 || authorized.isEmpty()) return;
            var rows = (List<Map<String, Object>>) call("queued", Map.of(
                    "authorized", authorized.stream().sorted().toList(), "active", active.keySet().stream().sorted().toList()));
            for (var row : rows.stream().limit(slots).toList()) {
                String id = (String) row.get("id"), kind = (String) row.get("kind");
                active.put(id, kind);
                pool.submit(() -> execute(id, false));
            }
        }

        @SuppressWarnings("unchecked")
        void execute(String id, boolean recovered) {
            try {
                if (!recovered && !set(id, Map.of("status", "running"))) return;
                var row = (Map<String, Object>) call("get", Map.of("id", id));
                if (!"running".equals(row.get("status"))) return;
                var entry = dailyPreparation(row);
                if (entry != null) {
                    var prepared = staging.prepare(root.checked(), entry);
                    finish(Map.of("id", id, "success", true, "result", Map.of("save_path", prepared.get("save_path"))));
                    return;
                }
                if (root != null && "catalog_refresh".equals(row.get("kind"))) {
                    var result = sources.getObject().refresh(root,map(row.get("args")).get("source"),
                            org.freequantdb.core.catalog.CatalogLocation.defaultSource(),false);
                    finish(Map.of("id",id,"success",true,"result",result));
                    return;
                }
                if (root != null && "subscription_check".equals(row.get("kind"))) {
                    var result = subscriptions.getObject().runScheduled(callback,id,map(row.get("args")));
                    calendars.invalidate();
                    finish(Map.of("id",id,"success",true,"result",result));
                    return;
                }
                if (standalone) throw new IllegalArgumentException("Unsupported standalone job");
                var request = new LinkedHashMap<String, Object>();
                request.put("callback", callback); request.put("id", id);
                request.put("kind", row.get("kind")); request.put("args", row.get("args"));
                var reply = bridge.invoke("job.execute", request);
                if (reply.status() != 200) {
                    String error = reply.value() instanceof Map<?, ?> value ? String.valueOf(value.get("error")) : "Job execution failed";
                    set(id, Map.of("status", "failed", "error", error));
                }
            } catch (Exception error) {
                set(id, Map.of("status", "failed", "error", String.valueOf(error.getMessage())));
            } finally {
                release(id);
            }
        }

        boolean set(Object id, Map<String, Object> values) {
            return Boolean.TRUE.equals(call("update", Map.of("id", id, "values", values)));
        }

        Object finish(Map<String, Object> args) {
            try {
                boolean updated;
                if (Boolean.TRUE.equals(args.get("success"))) {
                    final boolean catalogRefresh;
                    synchronized (this) { catalogRefresh = "catalog_refresh".equals(active.get(args.get("id"))); }
                    if (catalogRefresh) calendars.invalidate();
                    updated = set(args.get("id"), Map.of("status", "complete", "progress", 1,
                            "result", mapper.writeValueAsString(args.get("result")), "detail", "completed"));
                } else {
                    updated = set(args.get("id"), Map.of("status", "failed", "error", String.valueOf(args.get("error"))));
                }
                release((String) args.get("id"));
                return updated;
            } catch (JsonProcessingException error) {
                throw new IllegalArgumentException("Job result could not be encoded", error);
            }
        }

        void release(String id) {
            boolean removed;
            synchronized (this) { removed = active.remove(id) != null; }
            if (removed) tick();
        }

        synchronized boolean hasWork(Map<String, Object> args) {
            var excluded = args.get("exclude") instanceof List<?> list ? list : List.of();
            if (active.values().stream().anyMatch(kind -> !excluded.contains(kind))) return true;
            return Boolean.TRUE.equals(call("has_unfinished", Map.of("ids", new ArrayList<>(authorized), "excluded", excluded)));
        }

        @SuppressWarnings("unchecked")
        synchronized Object get(Object id) {
            var row = (Map<String, Object>) call("get", Map.of("id", id));
            return authorized.contains(id) ? row : ((List<?>) policy.handle("jobs.project", Map.of("rows", List.of(row), "authorized", List.of()))).get(0);
        }

        @SuppressWarnings("unchecked")
        synchronized Object list() {
            var rows = (List<Map<String, Object>>) call("recent", Map.of());
            var ids = rows.stream().map(row -> (String) row.get("id")).filter(authorized::contains).toList();
            return policy.handle("jobs.project", Map.of("rows", rows, "authorized", ids));
        }

        synchronized Object close() {
            if (!closed) { closed = true; pool.shutdown(); }
            boolean done = pool.isTerminated()
                    && !Boolean.TRUE.equals(call("owner_running", Map.of("ids", new ArrayList<>(authorized))));
            if (done && !forgotten) { call("owner_forget", Map.of("owner", callback)); forgotten = true; }
            return Map.of("closed", done);
        }
    }

    @PreDestroy
    void shutdown() { schedulers.values().forEach(scheduler -> scheduler.pool.shutdownNow()); }
}
