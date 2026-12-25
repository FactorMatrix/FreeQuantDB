package org.freequantdb.modules.jobs;

import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.modules.catalog.model.CatalogLocation;
import org.freequantdb.modules.download.service.TransferStaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import java.nio.file.Path;
import org.springframework.stereotype.Service;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Bounded scheduling of Java jobs for a locked data root. */
@Service
public class JobScheduler {
    private final Map<String, Scheduler> schedulers = new ConcurrentHashMap<>();
    private final JobStorage storage;
    private final JobManagement policy;
    private final ObjectMapper mapper;
    private final TransferStaging staging;
    private final PublicationVerifier verifier;

    @FunctionalInterface
    public interface SubscriptionCheck {
        Map<String,Object> run(String job, Map<String,Object> payload);
    }

    public JobScheduler(JobStorage storage, JobManagement policy, ObjectMapper mapper,
                        TransferStaging staging, PublicationVerifier verifier) {
        this.verifier = verifier;
        this.storage = storage; this.policy = policy; this.mapper = mapper;
        this.staging = staging;
    }

    @FunctionalInterface
    public interface Refresh {
        Map<String,Object> run(WorkerRoot root, Object source, String defaultSource, boolean activate) throws java.io.IOException;
    }

    public void open(String owner, String database, WorkerRoot root, SubscriptionCheck check,
                     Refresh refresh, Runnable invalidate) {
        root.requireDatabase(Path.of(database));
        storage.initialize(database);
        var session = new Scheduler(database, owner, root, check, refresh, invalidate);
        if (schedulers.putIfAbsent(owner, session) != null)
            throw new IllegalStateException("Job scheduler already open");
    }

    private Scheduler require(String owner) {
        var scheduler = schedulers.get(owner);
        if (scheduler == null) throw new IllegalArgumentException("Job scheduler is unavailable");
        return scheduler;
    }

    public void tick(String owner) { require(owner).tick(); }

    public Map<String,Object> submit(String owner, Kind kind, Map<String,Object> payload) {
        return require(owner).submit(kind, payload);
    }

    public Map<String,Object> get(String owner, String id) { return require(owner).get(id); }

    public List<Map<String,Object>> list(String owner) { return require(owner).list(); }

    public JobStorage.Page listPage(String owner, int offset, int limit) {
        return require(owner).listPage(offset, limit);
    }

    public boolean cancel(String owner, String id) {
        return require(owner).set(id, JobChange.cancel());
    }

    public boolean progress(String owner, String id, double fraction, String detail) {
        return require(owner).set(id, JobChange.progress(fraction, detail));
    }

    public boolean close(String owner) {
        var scheduler = require(owner);
        if (!scheduler.close()) return false;
        schedulers.remove(owner, scheduler);
        return true;
    }

    public enum Kind { transfer_prepare, catalog_refresh, subscription_check, verify_publication }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(Object value) {
        if (!(value instanceof Map<?, ?>)) throw new IllegalArgumentException("Invalid job parameters");
        return (Map<String, Object>) value;
    }

    /** Store a bounded summary in service_jobs instead of megabytes of unchanged catalog entries. */
    private static Map<String, Object> compactCatalogRefresh(Map<String, Object> full) {
        if (full == null) return Map.of();
        var summary = new LinkedHashMap<String, Object>();
        for (String key : List.of("source", "transport"))
            if (full.get(key) != null) summary.put(key, full.get(key));
        for (String key : List.of("added", "updated", "removed", "hidden")) {
            Object value = full.get(key);
            if (value instanceof List<?> list) {
                summary.put(key, list.size() <= 100 ? list : list.size());
            } else if (value != null) {
                summary.put(key, value);
            }
        }
        if (full.get("datasets") instanceof List<?> datasets) summary.put("datasets_count", datasets.size());
        if (full.get("packages") instanceof List<?> packages) summary.put("packages_count", packages.size());
        return summary;
    }

    private final class Scheduler {
        private final String path;
        private final String owner;
        private final WorkerRoot root;
        private final ExecutorService pool = Executors.newFixedThreadPool(2);
        private final Set<String> authorized = new HashSet<>();
        private final Map<String, String> active = new LinkedHashMap<>();
        private boolean closed;
        private boolean forgotten;

        private final SubscriptionCheck subscriptions;
        private final Refresh refresh;
        private final Runnable invalidate;

        Scheduler(String path, String owner, WorkerRoot root, SubscriptionCheck subscriptions,
                  Refresh refresh, Runnable invalidate) {
            this.refresh = refresh;
            this.invalidate = invalidate;
            this.path = path;
            this.owner = owner;
            this.root = root;
            this.subscriptions = subscriptions;
        }

        private String database() {
            root.checked();
            return path;
        }

        synchronized Map<String,Object> submit(Kind kind, Map<String,Object> payload) {
            if (closed) throw new IllegalArgumentException("Service jobs are stopping");
            String id = java.util.UUID.randomUUID().toString().replace("-", "");
            storage.create(database(), new JobStorage.Submission(id, kind.name(), owner, payload));
            authorized.add(id);
            tick();
            return Map.of("job_id", id, "status", "queued");
        }

        synchronized void tick() {
            int slots = 2 - active.size();
            if (closed || slots <= 0 || authorized.isEmpty()) return;
            for (var row : storage.queued(database(), authorized, active.keySet()).stream().limit(slots).toList()) {
                active.put(row.id(), row.kind());
                pool.submit(() -> execute(row.id()));
            }
        }

        void execute(String id) {
            try {
                if (!set(id, JobChange.start())) return;
                var row = storage.get(database(), id);
                if (!"running".equals(row.get("status"))) return;
                var payload = map(row.get("args"));
                var kind = Kind.valueOf((String) row.get("kind"));
                Object result = switch (kind) {
                    case transfer_prepare -> {
                        var prepared = staging.prepare(root.checked(), map(payload.get("entry")));
                        yield Map.of("save_path", prepared.get("save_path"));
                    }
                    case verify_publication -> {
                        var ids = ((List<?>) payload.get("identities")).stream().map(String.class::cast).toList();
                        yield Map.of("published", verifier.verify(root, database(), ids));
                    }
                    case catalog_refresh -> compactCatalogRefresh(refresh.run(root, payload.get("source"), CatalogLocation.defaultSource(), false));
                    case subscription_check -> subscriptions.run(id, payload);
                };
                if (kind != Kind.transfer_prepare) invalidate.run();
                set(id, JobChange.complete(mapper.writeValueAsString(result)));
            } catch (Exception error) {
                set(id, JobChange.failed(String.valueOf(error.getMessage())));
            } finally {
                release(id);
            }
        }

        boolean set(String id, JobChange values) {
            boolean changed = storage.update(database(), id, values);
            if (changed && switch (values.action()) {
                case COMPLETE, FAIL, CANCEL -> true;
                default -> false;
            }) synchronized (this) { authorized.remove(id); }
            return changed;
        }

        void release(String id) {
            boolean removed;
            synchronized (this) { removed = active.remove(id) != null; }
            if (removed) tick();
        }

        synchronized Map<String,Object> get(String id) {
            var row = storage.get(database(), id);
            return authorized.contains(id) ? row : policy.project(List.of(row), Set.of()).get(0);
        }

        synchronized List<Map<String,Object>> list() {
            return policy.project(storage.recent(database()), authorized);
        }

        synchronized JobStorage.Page listPage(int offset, int limit) {
            root.checkedRecently(2_000_000_000L);
            var page = storage.recentPage(path, offset, limit);
            return new JobStorage.Page(policy.project(page.jobs(), authorized), page.total(), page.offset(), page.limit());
        }

        synchronized boolean close() {
            if (!closed) { closed = true; pool.shutdown(); }
            if (!pool.isTerminated() || storage.ownerRunning(database(), authorized)) return false;
            if (!forgotten) { storage.forgetOwner(database(), owner); forgotten = true; }
            return true;
        }
    }

    @PreDestroy
    void shutdown() { schedulers.values().forEach(scheduler -> scheduler.pool.shutdownNow()); }
}
