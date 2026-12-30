package org.freequantdb.modules.planning.service;

import org.freequantdb.infrastructure.execution.RemoteExecutionException;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Serve the last good overview while one bounded background reader builds its successor. */
@Service
public final class OverviewSnapshot {
    private final ObjectMapper json;
    private final CatalogInspection catalog;
    private final Map<String, Snapshot> states = new HashMap<>();
    private final ExecutorService reader = Executors.newSingleThreadExecutor();

    public OverviewSnapshot(ObjectMapper json, CatalogInspection catalog) {
        this.json = json;
        this.catalog = catalog;
    }

    public Map<String,Object> overviewRead(Map<String,Object> args) {
        return workspace(args).get(args, true, Boolean.TRUE.equals(args.get("force")));
    }

    public Map<String,Object> overviewStatus(Map<String,Object> args) {
        boolean force = Boolean.TRUE.equals(args.get("force"));
        if (force) catalog.invalidateScopes(args);
        return workspace(args).get(args, false, force);
    }

    /** Invalidate only the owner that committed a mutation. Never create a reader for a headless transfer. */
    public void invalidate(String workspace) {
        catalog.invalidateScopes(Map.of("workspace", workspace));
        Snapshot state;
        synchronized (states) { state = states.get(workspace); }
        if (state != null) state.invalidate();
    }

    private Snapshot workspace(Map<String,Object> args) {
        String id = (String) args.get("workspace");
        synchronized (states) {
            return states.computeIfAbsent(id, unused -> {
                var guard = new WorkerRoot(Path.of((String) args.get("root")));
                return new Snapshot(guard, json, reader, options -> {
                    var request = new LinkedHashMap<>(options);
                    request.put("today", LocalDate.now().toString());
                    return catalog.buildOverview(request);
                }, catalog::activeAdoptionProgress);
            });
        }
    }

    public void release(String workspace) {
        Snapshot state;
        synchronized (states) { state = states.remove(workspace); }
        if (state != null) state.close();
        catalog.invalidateScopes(Map.of("workspace",workspace));
    }

    @PreDestroy void close() {
        synchronized (states) { states.values().forEach(Snapshot::close); states.clear(); }
        reader.shutdownNow();
    }

    interface Build { Map<String,Object> apply(Map<String,Object> args) throws IOException; }

    static final class Snapshot {
        private final WorkerRoot guard;
        private final Path file;
        private final ObjectMapper json;
        private final Executor reader;
        private final Build build;
        private final java.util.function.Supplier<Map<String, Object>> fallbackProgress;
        private Map<String,Object> saved = Map.of(), latest = Map.of(), adoptCallbacks = Map.of(), adoptBody = Map.of();
        private volatile Map<String,Object> progress;
        private boolean closed, running, adoptPending;
        private long requested, active, completed, refreshAt;
        private String error;

        Snapshot(WorkerRoot guard, ObjectMapper json, Executor reader, Build build) {
            this(guard, json, reader, build, () -> null);
        }

        Snapshot(WorkerRoot guard, ObjectMapper json, Executor reader, Build build,
                 java.util.function.Supplier<Map<String, Object>> fallbackProgress) {
            this.guard = guard;
            this.json = json;
            this.reader = reader;
            this.build = build;
            this.fallbackProgress = fallbackProgress == null ? () -> null : fallbackProgress;
            try {
                file = LocalFileEvidence.checked(guard.checked(), ".state/state/dashboard-overview.json");
            } catch (IOException e) { throw new IllegalArgumentException("Cannot locate the overview cache", e); }
            try (var input = Files.newInputStream(file)) {
                var persisted = json.readValue(input, new TypeReference<Map<String,Object>>() {});
                if (Integer.valueOf(1).equals(persisted.get("version")) && persisted.get("generation") instanceof String
                        && persisted.get("updated_at") instanceof String && persisted.get("summary") instanceof Map<?,?> summary
                        && summary.get("datasets") instanceof List<?> && summary.get("totals") instanceof Map<?,?>) saved = persisted;
            } catch (IOException ignored) { /* Missing and interrupted cache files are rebuilt from catalog. */ }
        }

        synchronized Map<String,Object> get(Map<String,Object> args, boolean includeSummary, boolean force) {
            latest = args;
            boolean adopt = Boolean.TRUE.equals(args.get("adopt"));
            if (adopt) {
                adoptPending = true;
                adoptBody = args.get("body") instanceof Map<?, ?> m
                        ? new LinkedHashMap<>((Map<String, Object>) m)
                        : Map.of();
                var callbacks = new HashMap<String, Object>();
                for (String key : List.of("_session_supplier", "_on_inventory_mutated", "_on_authorize")) {
                    if (args.containsKey(key)) callbacks.put(key, args.get(key));
                }
                adoptCallbacks = callbacks;
            }
            if (!closed) {
                if (!running && (force || refreshAt == 0 || System.nanoTime() - refreshAt >= 0)) {
                    requested++;
                    running = true;
                    reader.execute(this::refresh);
                } else if (running && adopt && active == requested) {
                    requested++;
                }
            }
            var status = new LinkedHashMap<String,Object>();
            var activeProgress = progress != null ? progress : fallbackProgress.get();
            status.put("state", running ? "refreshing" : error == null ? "ready" : "failed");
            status.put("generation", saved.get("generation"));
            status.put("request", requested); status.put("completed", completed);
            status.put("updated_at", saved.get("updated_at")); status.put("error", error);
            if (activeProgress != null) {
                var enriched = new LinkedHashMap<>(activeProgress);
                if (running && adoptPending && active != requested) {
                    enriched.put("queued", true);
                }
                status.put("progress", enriched);
            }
            if (!includeSummary) return status;
            var result = new LinkedHashMap<String,Object>();
            result.put("summary", saved.get("summary")); result.put("status", status);
            return result;
        }

        synchronized void invalidate() {
            refreshAt = 0;
            if (!closed && running && active == requested) requested++;
        }

        private void refresh() {
            while (true) {
                Map<String,Object> args;
                boolean adopt;
                Map<String,Object> callbacks;
                Map<String,Object> body;
                synchronized (this) {
                    if (closed) return;
                    active = requested; args = latest;
                    adopt = adoptPending;
                    adoptPending = false;
                    callbacks = adopt ? adoptCallbacks : Map.of();
                    body = adopt ? adoptBody : Map.of();
                    if (adopt) { adoptCallbacks = Map.of(); adoptBody = Map.of(); }
                }
                if (adopt) {
                    var copy = new LinkedHashMap<>(args);
                    copy.put("adopt", true);
                    copy.put("body", body);
                    copy.putAll(callbacks);
                    copy.put("_progress_consumer", (java.util.function.Consumer<Map<String, Object>>) p -> progress = p);
                    args = copy;
                } else {
                    var copy = new LinkedHashMap<>(args);
                    copy.put("_progress_consumer", (java.util.function.Consumer<Map<String, Object>>) p -> progress = p);
                    args = copy;
                }
                Map<String,Object> next = null;
                String problem = null;
                try {
                    guard.checked();
                    var summary = build.apply(args);
                    guard.checked();
                    next = Map.of("version", 1, "generation", UUID.randomUUID().toString().replace("-", ""),
                            "updated_at", Instant.now().toString(), "summary", summary);
                } catch (Exception e) {
                    RemoteExecutionException remote = findRemoteError(e);
                    problem = remote != null && remote.getMessage() != null && !remote.getMessage().isBlank()
                            ? "远程数据侧执行失败：" + remote.getMessage()
                            : "读取数据目录失败，请重试校验本地数据。";
                    System.err.println("Could not refresh dashboard overview: " + e.getMessage());
                } finally {
                    progress = null;
                }
                if (next != null) {
                    try {
                        guard.checked();
                        Path pending = Files.createTempFile(file.getParent(), ".overview-", ".tmp");
                        try {
                            json.writeValue(pending.toFile(), next);
                            synchronized (this) {
                                if (closed) return;
                                guard.checked();
                                Files.move(pending, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                            }
                        } finally {
                            guard.checked();
                            Files.deleteIfExists(pending);
                        }
                    } catch (IOException | IllegalArgumentException e) {
                        System.err.println("Could not save dashboard overview: " + e.getMessage());
                    }
                }
                synchronized (this) {
                    if (closed) return;
                    if (next != null) saved = next;
                    completed = active; error = problem;
                    refreshAt = System.nanoTime() + Duration.ofSeconds(problem == null ? 300 : 15).toNanos();
                    if (completed == requested) { running = false; return; }
                }
            }
        }
        synchronized void close() { closed = true; }

        private static RemoteExecutionException findRemoteError(Throwable error) {
            for (Throwable t = error; t != null; t = t.getCause()) {
                if (t instanceof RemoteExecutionException remote) return remote;
            }
            return null;
        }
    }
}
