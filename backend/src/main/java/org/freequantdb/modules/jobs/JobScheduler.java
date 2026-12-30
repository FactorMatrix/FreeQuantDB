package org.freequantdb.modules.jobs;

import org.freequantdb.infrastructure.sqlite.WorkerRoot;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Generic bounded job scheduler for a locked data root.
 *
 * <p>Decoupled from concrete business modules: job kinds are dispatched exclusively through
 * registered {@link JobHandler} beans or session-scoped handlers supplied when opening an owner.
 */
@Service
public class JobScheduler {
    private final Map<String, Scheduler> schedulers = new ConcurrentHashMap<>();
    private final JobStorage storage;
    private final JobManagement policy;
    private final ObjectMapper mapper;
    private final Map<String, JobHandler> registeredHandlers = new ConcurrentHashMap<>();

    @Autowired
    public JobScheduler(JobStorage storage, JobManagement policy, ObjectMapper mapper, List<JobHandler> handlers) {
        this.storage = storage;
        this.policy = policy;
        this.mapper = mapper;
        if (handlers != null) {
            for (JobHandler handler : handlers) {
                registerHandler(handler);
            }
        }
    }

    /** Register a job handler dynamically (also useful for isolated module unit tests). */
    public void registerHandler(JobHandler handler) {
        if (handler == null || handler.kind() == null || handler.kind().isBlank()) {
            throw new IllegalArgumentException("Job handler must declare a non-blank kind");
        }
        registeredHandlers.put(handler.kind(), handler);
    }

    public boolean supportsKind(String kind) {
        return kind != null && registeredHandlers.containsKey(kind);
    }

    public void open(String owner, String database, WorkerRoot root,
                     Map<String, JobHandler> sessionHandlers, Runnable invalidate) {
        root.requireDatabase(Path.of(database));
        storage.initialize(database);
        var session = new Scheduler(database, owner, root,
                sessionHandlers == null ? Map.of() : Map.copyOf(sessionHandlers),
                invalidate == null ? () -> {} : invalidate);
        if (schedulers.putIfAbsent(owner, session) != null)
            throw new IllegalStateException("Job scheduler already open");
    }

    private Scheduler require(String owner) {
        var scheduler = schedulers.get(owner);
        if (scheduler == null) throw new IllegalArgumentException("Job scheduler is unavailable");
        return scheduler;
    }

    public void tick(String owner) { require(owner).tick(); }

    public Map<String, Object> submit(String owner, Kind kind, Map<String, Object> payload) {
        return submit(owner, kind.name(), payload);
    }

    public Map<String, Object> submit(String owner, String kind, Map<String, Object> payload) {
        return require(owner).submit(kind, payload);
    }

    public Map<String, Object> get(String owner, String id) { return require(owner).get(id); }

    public List<Map<String, Object>> list(String owner) { return require(owner).list(); }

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

    /** Well-known built-in persisted job kind names; new kinds need not be added here. */
    public enum Kind { transfer_prepare, catalog_refresh, subscription_check, verify_publication }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(Object value) {
        if (!(value instanceof Map<?, ?>)) throw new IllegalArgumentException("Invalid job parameters");
        return (Map<String, Object>) value;
    }

    private final class Scheduler {
        private final String path;
        private final String owner;
        private final WorkerRoot root;
        private final ExecutorService pool = Executors.newFixedThreadPool(2);
        private final Set<String> authorized = new HashSet<>();
        private final Map<String, String> active = new LinkedHashMap<>();
        private final Map<String, JobHandler> sessionHandlers;
        private final Runnable invalidate;
        private boolean closed;
        private boolean forgotten;

        Scheduler(String path, String owner, WorkerRoot root,
                  Map<String, JobHandler> sessionHandlers, Runnable invalidate) {
            this.path = path;
            this.owner = owner;
            this.root = root;
            this.sessionHandlers = sessionHandlers;
            this.invalidate = invalidate;
        }

        private String database() {
            root.checked();
            return path;
        }

        private JobHandler resolveHandler(String kind) {
            JobHandler handler = sessionHandlers.get(kind);
            if (handler == null) handler = registeredHandlers.get(kind);
            if (handler == null) throw new IllegalArgumentException("Unsupported job kind: " + kind);
            return handler;
        }

        synchronized Map<String, Object> submit(String kind, Map<String, Object> payload) {
            if (closed) throw new IllegalArgumentException("Service jobs are stopping");
            resolveHandler(kind);
            String id = java.util.UUID.randomUUID().toString().replace("-", "");
            storage.create(database(), new JobStorage.Submission(id, kind, owner, payload));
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
                String kind = (String) row.get("kind");
                JobHandler handler = resolveHandler(kind);
                JobContext context = new JobContext(id, root, database(),
                        (fraction, detail) -> set(id, JobChange.progress(fraction, detail)));
                Object result = handler.execute(context, payload);
                if (handler.invalidatesInventory()) invalidate.run();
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

        synchronized Map<String, Object> get(String id) {
            var row = storage.get(database(), id);
            return authorized.contains(id) ? row : policy.project(List.of(row), Set.of()).get(0);
        }

        synchronized List<Map<String, Object>> list() {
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
