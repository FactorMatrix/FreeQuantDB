package org.freequantdb.modules.catalog.service;

import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.storage.model.LocalFileEvidence;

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
public final class OverviewSnapshot implements ManagementDomain {
    private final ObjectMapper json;
    private final CatalogInspection catalog;
    private final Map<String, Snapshot> states = new HashMap<>();
    private final ExecutorService reader = Executors.newSingleThreadExecutor();

    public OverviewSnapshot(ObjectMapper json, CatalogInspection catalog) {
        this.json = json;
        this.catalog = catalog;
    }
    public Set<String> operations() { return Set.of("overview.read", "overview.status", "overview.invalidate", "overview.close"); }

    public Object handle(String op, Map<String,Object> args) {
        String id = (String) args.get("workspace");
        Snapshot state;
        synchronized (states) {
            if ("overview.close".equals(op)) {
                state = states.remove(id);
                if (state != null) state.close();
                return true;
            }
            state = states.computeIfAbsent(id, unused -> {
                var guard = new WorkerRoot(Path.of((String) args.get("root")));
                return new Snapshot(guard, json, reader, options -> {
                    var request = new LinkedHashMap<>(options);
                    request.put("today", LocalDate.now().toString());
                    return catalog.buildOverview(request);
                });
            });
        }
        if ("overview.invalidate".equals(op)) {
            catalog.handle("workbench.invalidate_scopes", args);
            state.invalidate(args);
            return true;
        }
        return state.get(args, "overview.read".equals(op), Boolean.TRUE.equals(args.get("force")));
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
        private Map<String,Object> saved = Map.of(), latest = Map.of();
        private boolean closed, running;
        private long requested, active, completed, refreshAt;
        private String error;

        Snapshot(WorkerRoot guard, ObjectMapper json, Executor reader, Build build) {
            this.guard = guard;
            this.json = json;
            this.reader = reader;
            this.build = build;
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
            if (!running && !closed && (force || refreshAt == 0 || System.nanoTime() - refreshAt >= 0)) {
                requested++;
                running = true;
                reader.execute(this::refresh);
            }
            var status = new LinkedHashMap<String,Object>();
            status.put("state", running ? "refreshing" : error == null ? "ready" : "failed");
            status.put("generation", saved.get("generation"));
            status.put("request", requested); status.put("completed", completed);
            status.put("updated_at", saved.get("updated_at")); status.put("error", error);
            if (!includeSummary) return status;
            var result = new LinkedHashMap<String,Object>();
            result.put("summary", saved.get("summary")); result.put("status", status);
            return result;
        }

        synchronized void invalidate(Map<String,Object> args) {
            latest = args;
            refreshAt = 0;
            if (!closed && running && active == requested) requested++;
        }

        private void refresh() {
            while (true) {
                Map<String,Object> args;
                synchronized (this) {
                    if (closed) return;
                    active = requested; args = latest;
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
                    problem = "读取数据目录失败，请重试校验本地数据。";
                    System.err.println("Could not refresh dashboard overview: " + e.getMessage());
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
    }
}
