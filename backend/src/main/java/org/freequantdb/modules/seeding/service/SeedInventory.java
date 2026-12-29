package org.freequantdb.modules.seeding.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.execution.ExecutionConfig;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.infrastructure.torrent.TorrentSessions;
import org.freequantdb.modules.download.api.DownloadTaskApi;
import org.freequantdb.modules.download.service.DownloadManagement;
import org.freequantdb.modules.storage.api.InventoryReadApi;
import org.freequantdb.modules.storage.service.SnapshotFiles;
import org.freequantdb.modules.transfer.service.SeedingManagement;
import org.freequantdb.modules.validation.service.FileIntegrityValidator;
import org.springframework.stereotype.Service;

/**
 * Scan a coherent inventory snapshot once to restore the data root's allowed seeds.
 *
 * <p>Batch file stat inspection executes via {@link ExecutionRouter} ({@code seeding.stat_batch})
 * using the exact same handler in local mode and remote SSH mode, avoiding per-file SMB stat loops.
 */
@Service
public class SeedInventory {
    private final InventoryReadApi inventory;
    private final SeedingManagement policy;
    private final ObjectMapper mapper;
    private final AsyncOperations jobs;
    private final ExecutorService scans = Executors.newSingleThreadExecutor();

    private record Snapshot(Path root, Map<String, TorrentSessions.SeedFile> candidates, List<String> order) {}
    private final Map<String, Snapshot> snapshots = new ConcurrentHashMap<>();
    private final TorrentSessions sessions;
    private final DownloadTaskApi tasks;
    private final ExecutionRouter router;

    public SeedInventory(
            InventoryReadApi inventory,
            SeedingManagement policy,
            ObjectMapper mapper,
            AsyncOperations jobs,
            TorrentSessions sessions,
            DownloadTaskApi tasks,
            ExecutionRouter router) {
        this.sessions = sessions;
        this.tasks = tasks;
        this.inventory = inventory;
        this.policy = policy;
        this.mapper = mapper;
        this.jobs = jobs;
        this.router = router;
    }

    @PreDestroy void close() { scans.shutdownNow(); }

    public CompletableFuture<Map<String, Object>> scanInventory(Map<String, Object> args) {
        return jobs.submit(scans, () -> scan(args));
    }

    public Object releaseInventory(Map<String, Object> args) {
        snapshots.remove((String) args.get("snapshot"));
        return true;
    }

    @SdkOperation("seeding.reconcile_inventory")
    public Object reconcileInventory(Map<String, Object> args) {
        var snapshot = snapshot(args);
        var blocked = strings(args, "blocked");
        var authorized = strings(args, "authorized");
        authorized.retainAll(snapshot.candidates().keySet());
        if (!authorized.isEmpty()) {
            var rows = (List<?>) tasks.taskScheduled(Map.of("path", args.get("path"),
                    "ids", authorized, "states", DownloadManagement.workStates(), "first_only", false));
            for (Object item : rows) blocked.add((String) ((Map<?, ?>) item).get("id"));
        }
        return sessions.reconcileSeeds((String) args.get("session"), snapshot.root(), snapshot.candidates(),
                snapshot.order(), strings(args, "verifying"), blocked, Boolean.TRUE.equals(args.get("automatic")));
    }

    public Object inventoryState(Map<String, Object> args) {
        var snapshot = snapshot(args);
        var sessionId = (String) args.get("session");
        var facts = new HashMap<>(args);
        facts.put("eligible", args.get("snapshot") != null ? snapshot.candidates().size() : null);
        Map<String, Object> observation = sessionId != null
                ? sessions.seedStatus(sessionId, snapshot.root(), snapshot.candidates().keySet(),
                        Boolean.TRUE.equals(args.get("include_transfers")))
                : Map.of("observed", Map.of(), "transfers", List.of());
        facts.put("observed", observation.get("observed"));
        return Map.of("provision", policy.seedingNativeState(facts), "transfers", observation.get("transfers"));
    }

    private Snapshot snapshot(Map<String, Object> args) {
        Path root = Path.of((String) args.get("root")).toAbsolutePath().normalize();
        if (!(args.get("snapshot") instanceof String token)) return new Snapshot(root, Map.of(), List.of());
        var snapshot = snapshots.get(token);
        if (snapshot == null || !root.equals(snapshot.root()))
            throw new IllegalArgumentException("Seed inventory snapshot is unavailable");
        return snapshot;
    }

    private static Set<String> strings(Map<String, Object> args, String key) {
        var ids = new HashSet<String>();
        for (Object value : (List<?>) args.get(key)) ids.add((String) value);
        return ids;
    }

    private record Inventory(Map<String, Map<String, Object>> entries, Map<String, Object> verified, Set<String> active) {}

    @SuppressWarnings("unchecked")
    private Map<String, Object> scan(Map<String, Object> args) {
        var files = (Inventory) SqliteAccess.transaction(args.get("path"), true, connection -> {
            var entries = new LinkedHashMap<String, Map<String, Object>>();
            for (Map<?, ?> row : (List<Map<?, ?>>) inventory.active(connection, Map.of())) {
                var body = mapper.readValue((String) row.get("body"), new TypeReference<Map<String, Object>>() {});
                String infoHash = (String) body.get("info_hash");
                if (infoHash != null && !infoHash.isBlank()) entries.put(infoHash, body);
            }
            var active = Set.copyOf(entries.keySet());
            var verified = (Map<String, Object>) inventory.verified(connection, null);
            if (!verified.isEmpty()) {
                var history = (Set<?>) policy.seedingHistory(Map.of("active", active, "verified", verified.keySet(),
                        "uploading", args.get("uploading"), "keepOld", args.get("keep_old")));
                entries.putAll((Map<String, Map<String, Object>>) inventory.byHash(connection, List.copyOf(history)));
            }
            return new Inventory(entries, verified, active);
        });
        var select = new LinkedHashMap<String, Object>();
        select.put("scopes", args.get("scopes"));
        select.put("start", args.get("start"));
        select.put("end", args.get("end"));
        select.put("entries", files.entries().entrySet().stream().map(row -> selection(row.getKey(), row.getValue())).toList());
        var included = (List<String>) policy.seedingSelect(select);
        Path root = Path.of((String) args.get("root")).toAbsolutePath().normalize();
        ExecutionConfig exec = args.get("execution_config") instanceof ExecutionConfig cfg ? cfg : null;
        Map<?, ?> nativeIssues = (Map<?, ?>) args.get("native_issues");

        var statItems = new ArrayList<Map<String, Object>>(included.size());
        var details = new HashMap<String, String>();
        var preFailed = new HashMap<String, String>();
        for (String id : included) {
            var body = files.entries().get(id);
            try {
                var item = new LinkedHashMap<String, Object>();
                item.put("id", id);
                item.put("immutable", SnapshotFiles.relativeImmutable(body));
                item.put("metadata", SnapshotFiles.relativeMetadata(body));
                if (files.active().contains(id)) {
                    item.put("visible", SnapshotFiles.relativeVisible(body));
                }
                statItems.add(item);
            } catch (IllegalArgumentException error) {
                preFailed.put(id, "data_invalid");
                details.put(id, String.valueOf(error.getMessage()));
            }
        }

        Map<String, Map<String, Object>> statById = new HashMap<>(statItems.size());
        if (!statItems.isEmpty()) {
            try {
                Map<String, Object> raw = router.execute(
                        exec, root, "seeding.stat_batch", Map.of("items", statItems),
                        Duration.ofMinutes(5), null, this::executeDataSideStat);
                if (raw.get("observations") instanceof List<?> rawObs) {
                    for (Object o : rawObs) {
                        if (o instanceof Map<?, ?> m && m.get("id") instanceof String id) {
                            statById.put(id, (Map<String, Object>) m);
                        }
                    }
                }
                if (raw.get("details") instanceof Map<?, ?> rawDetails) {
                    rawDetails.forEach((k, v) -> {
                        if (k instanceof String ks && v instanceof String vs) details.put(ks, vs);
                    });
                }
            } catch (IOException error) {
                throw new UncheckedIOException(error);
            }
        }

        var observations = new ArrayList<Map<String, Object>>(included.size());
        for (String id : included) {
            var observation = new LinkedHashMap<String, Object>();
            observation.put("id", id);
            observation.put("nativeError", nativeIssues.containsKey(id));
            if (preFailed.containsKey(id)) {
                observation.put("error", preFailed.get(id));
            } else if (statById.containsKey(id)) {
                observation.putAll(statById.get(id));
                observation.put("nativeError", nativeIssues.containsKey(id));
            } else {
                observation.put("error", "published_but_local_missing");
            }
            if (!observation.containsKey("error") && files.verified().get(id) instanceof Map<?, ?> evidence) {
                observation.put("verified", Map.of("size", evidence.get("size"), "mtime", evidence.get("mtime_ns")));
            }
            observations.add(observation);
        }

        var rejected = (Map<?, ?>) policy.seedingClassify(Map.of("entries", observations));
        var ready = new LinkedHashMap<String, TorrentSessions.SeedFile>();
        var issues = new ArrayList<Map<String, Object>>();
        for (String id : included) {
            var body = files.entries().get(id);
            Object reason = rejected.get(id);
            if (reason == null) {
                String file = (String) body.get("file");
                String magnet = (String) body.get("magnet");
                String scope = body.get("scope") instanceof String s && !s.isBlank() ? s : null;
                ready.put(id, new TorrentSessions.SeedFile(file.substring(file.lastIndexOf('/') + 1),
                        body.get("size") instanceof Number n ? n.longValue() : null, magnet, scope));
            } else {
                var issue = new LinkedHashMap<String, Object>();
                issue.put("entry", body);
                issue.put("reason", reason);
                if ("data_invalid".equals(reason)) issue.put("detail", details.getOrDefault(id,
                        nativeIssues.containsKey(id) ? String.valueOf(nativeIssues.get(id)) : ""));
                issues.add(issue);
            }
        }
        String token = UUID.randomUUID().toString();
        snapshots.put(token, new Snapshot(root, ready, List.copyOf(ready.keySet())));
        return Map.of("snapshot", token, "eligible", ready.size(), "issues", issues);
    }

    /**
     * Unified data-side handler for {@code seeding.stat_batch}, executed verbatim locally and
     * inside {@code DataLocalWorker} with bounded {@code ioConcurrency}. Never touches SQLite.
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> executeDataSideStat(
            Path root,
            Map<String, Object> payload,
            int ioConcurrency,
            Consumer<Map<String, Object>> onProgress) {
        List<Map<String, Object>> items = payload.get("items") instanceof List<?> raw
                ? (List<Map<String, Object>>) raw : List.of();
        var details = new ConcurrentHashMap<String, String>();
        List<Map<String, Object>> observations = FileIntegrityValidator.runBounded(items, ioConcurrency, item -> {
            String id = String.valueOf(item.getOrDefault("id", ""));
            var obs = new LinkedHashMap<String, Object>();
            obs.put("id", id);
            try {
                String immRel = (String) item.get("immutable");
                String visRel = (String) item.get("visible");
                String metaRel = (String) item.get("metadata");
                var stamps = new ArrayList<Map<String, Object>>(2);
                stamps.add(stamp(LocalFileEvidence.checked(root, immRel)));
                if (visRel != null && !visRel.isBlank()) {
                    stamps.add(stamp(LocalFileEvidence.checked(root, visRel)));
                }
                obs.put("files", stamps);
                obs.put("metadata", Files.isRegularFile(LocalFileEvidence.checked(root, metaRel), LinkOption.NOFOLLOW_LINKS));
            } catch (NoSuchFileException error) {
                obs.put("error", "published_but_local_missing");
            } catch (IOException | IllegalArgumentException error) {
                obs.put("error", "data_invalid");
                details.put(id, String.valueOf(error.getMessage()));
            }
            return obs;
        });
        return Map.of("observations", observations, "details", new LinkedHashMap<>(details));
    }

    private static Map<String, Object> selection(String id, Map<String, Object> entry) {
        var result = new LinkedHashMap<String, Object>();
        result.put("id", id);
        result.put("scope", entry.get("scope"));
        result.put("first", entry.get("start_date"));
        result.put("last", entry.get("end_date"));
        return result;
    }

    private static Map<String, Object> stamp(Path file) throws IOException {
        List<Number> value;
        try { value = LocalFileEvidence.stamp(file); }
        catch (LocalFileEvidence.NotRegular error) {
            return Map.of("regular", false, "device", "", "inode", "", "size", 0, "mtime", 0);
        }
        if (value == null) throw new NoSuchFileException(file.toString());
        return Map.of("regular", true, "device", value.get(0).toString(), "inode", value.get(1).toString(),
                "size", value.get(2), "mtime", value.get(3));
    }
}
