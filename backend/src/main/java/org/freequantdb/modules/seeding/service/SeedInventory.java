package org.freequantdb.modules.seeding.service;

import org.freequantdb.common.SdkOperation;
import java.util.concurrent.CompletableFuture;
import org.freequantdb.modules.transfer.service.SeedingManagement;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.modules.storage.service.SnapshotFiles;
import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.infrastructure.torrent.TorrentSessions;
import org.freequantdb.modules.download.repository.TaskStorage;
import org.freequantdb.modules.download.service.DownloadManagement;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Scan a coherent inventory snapshot once to restore the data root's allowed seeds. */
@Service
public class SeedInventory {
    private final InventoryQueryStorage inventory;
    private final SeedingManagement policy;
    private final ObjectMapper mapper;
    private final AsyncOperations jobs;
    private final ExecutorService scans = Executors.newSingleThreadExecutor();

    private record Snapshot(Path root, Map<String, TorrentSessions.SeedFile> candidates, List<String> order) {}
    private final Map<String, Snapshot> snapshots = new ConcurrentHashMap<>();
    private final TorrentSessions sessions;
    private final TaskStorage tasks;

    public SeedInventory(InventoryQueryStorage inventory, SeedingManagement policy, ObjectMapper mapper,
                         AsyncOperations jobs, TorrentSessions sessions, TaskStorage tasks) {
        this.sessions = sessions;
        this.tasks = tasks;
        this.inventory = inventory;
        this.policy = policy;
        this.mapper = mapper;
        this.jobs = jobs;
    }

    @PreDestroy void close() { scans.shutdownNow(); }

    public CompletableFuture<Map<String, Object>> scanInventory(Map<String, Object> args) {
        return jobs.submit(scans, () -> scan(args));
    }

    public Object releaseInventory(Map<String, Object> args) {
        return seedInventory(Step.RELEASE_INVENTORY, args);
    }

    @SdkOperation("seeding.reconcile_inventory")
    public Object reconcileInventory(Map<String, Object> args) {
        return seedInventory(Step.RECONCILE_INVENTORY, args);
    }

    public Object inventoryState(Map<String, Object> args) {
        return seedInventory(Step.INVENTORY_STATE, args);
    }

    private enum Step {
        RELEASE_INVENTORY, RECONCILE_INVENTORY, INVENTORY_STATE
    }

    private Object seedInventory(Step operation, Map<String, Object> args) {
        if (operation == Step.RELEASE_INVENTORY) {
            snapshots.remove((String) args.get("snapshot"));
            return true;
        }
        Path root = Path.of((String) args.get("root")).toAbsolutePath().normalize();
        Map<String, TorrentSessions.SeedFile> wanted = Map.of();
        List<String> order = List.of();
        if (args.get("snapshot") instanceof String token) {
            var snapshot = snapshots.get(token);
            if (snapshot == null || !root.equals(snapshot.root()))
                throw new IllegalArgumentException("Seed inventory snapshot is unavailable");
            wanted = snapshot.candidates();
            order = snapshot.order();
        }
        var sessionId = (String) args.get("session");
        if (operation == Step.INVENTORY_STATE) {
            var facts = new HashMap<>(args);
            facts.put("eligible", args.get("snapshot") != null ? wanted.size() : null);
            Map<String, Object> observation = sessionId != null
                    ? sessions.seedStatus(sessionId, root, wanted.keySet(), Boolean.TRUE.equals(args.get("include_transfers")))
                    : Map.of("observed", Map.of(), "transfers", List.of());
            facts.put("observed", observation.get("observed"));
            return Map.of("provision", policy.seedingNativeState(facts), "transfers", observation.get("transfers"));
        }
        var blocked = strings(args, "blocked");
        var authorized = strings(args, "authorized");
        authorized.retainAll(wanted.keySet());
        if (!authorized.isEmpty()) {
            var rows = (List<?>) tasks.taskScheduled(Map.of("path", args.get("path"),
                    "ids", authorized, "states", DownloadManagement.workStates(), "first_only", false));
            for (Object item : rows) blocked.add((String) ((Map<?, ?>) item).get("id"));
        }
        return sessions.reconcileSeeds(sessionId, root, wanted, order, strings(args, "verifying"), blocked,
                Boolean.TRUE.equals(args.get("automatic")));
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
                entries.put((String) body.get("info_hash"), body);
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
        Map<?, ?> nativeIssues = (Map<?, ?>) args.get("native_issues");
        var observations = new ArrayList<Map<String, Object>>(included.size());
        var details = new HashMap<String, String>();
        for (String id : included) {
            var observation = new LinkedHashMap<String, Object>();
            observation.put("id", id);
            observation.put("nativeError", nativeIssues.containsKey(id));
            var body = files.entries().get(id);
            try {
                var stamps = new ArrayList<Map<String, Object>>(2);
                stamps.add(stamp(SnapshotFiles.immutable(root, body)));
                if (files.active().contains(id)) stamps.add(stamp(SnapshotFiles.visible(root, body)));
                observation.put("files", stamps);
                observation.put("metadata", Files.isRegularFile(SnapshotFiles.metadata(root, body), LinkOption.NOFOLLOW_LINKS));
                if (files.verified().get(id) instanceof Map<?, ?> evidence)
                    observation.put("verified", Map.of("size", evidence.get("size"), "mtime", evidence.get("mtime_ns")));
            } catch (NoSuchFileException error) {
                observation.put("error", "published_but_local_missing");
            } catch (IOException | IllegalArgumentException error) {
                observation.put("error", "data_invalid");
                details.put(id, String.valueOf(error.getMessage()));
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
                String scope = body.get("dataset") instanceof String d && body.get("frequency") instanceof String f
                        ? d + "/" + f : null;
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

    private static Map<String, Object> selection(String id, Map<String, Object> entry) {
        var result = new LinkedHashMap<String, Object>();
        result.put("id", id);
        result.put("scope", entry.get("dataset") + "/" + entry.get("frequency"));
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
