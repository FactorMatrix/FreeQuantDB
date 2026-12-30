package org.freequantdb.modules.maintenance.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.modules.download.service.LocalMaintenance;
import org.freequantdb.modules.storage.service.LocalRemovalFiles;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.sqlite.RootFileLock;
import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.infrastructure.torrent.LocalTorrentRemoval;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.storage.model.EntryContract;
import org.freequantdb.modules.storage.service.LocalCatalogScan;
import org.freequantdb.modules.download.service.DownloadManagement;
import org.freequantdb.modules.market.service.MarketDefinitions;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;
import org.freequantdb.modules.storage.api.InventoryReadApi;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/** Rebuild the exact preview fingerprint under the publication lock before a local-only removal. */
@Service
public final class LocalPackageRemoval {
    private final InventoryReadApi inventory;
    private final DatasetRegistryApi registry;
    private final LocalCatalogScan catalog;
    private final MarketDefinitions market;
    private final LocalMaintenance policy;
    private final LocalRemovalFiles files;
    private final LocalTorrentRemoval torrents;
    private final AsyncOperations jobs;
    private final ObjectMapper mapper;

    LocalPackageRemoval(InventoryReadApi inventory, DatasetRegistryApi registry, LocalCatalogScan catalog,
                        MarketDefinitions market, LocalMaintenance policy, LocalRemovalFiles files,
                        LocalTorrentRemoval torrents, AsyncOperations jobs, ObjectMapper mapper) {
        this.inventory = inventory;
        this.registry = registry;
        this.catalog = catalog;
        this.market = market;
        this.policy = policy;
        this.files = files;
        this.torrents = torrents;
        this.jobs = jobs;
        this.mapper = mapper;
    }

    public CompletableFuture<Map<String,Object>> previewPackages(Map<String, Object> args) {
        return localPackageRemoval(false, args);
    }

    public CompletableFuture<Map<String,Object>> deletePackages(Map<String, Object> args) {
        return localPackageRemoval(true, args);
    }

    private CompletableFuture<Map<String,Object>> localPackageRemoval(boolean remove, Map<String, Object> args) {
        if (remove) policy.localValidateIds(Collections.singletonMap("ids", args.get("ids")));
        String scope = CatalogManifest.requireScope(args);
        return jobs.submit(() -> {
            var guard = new WorkerRoot(Path.of((String) args.get("root")));
            Path root = guard.checked();
            try {
                if (!remove) return Map.of("items", packages(root, scope).values().stream().map(Selection::item).toList());
                try (var ignored = RootFileLock.acquire(LocalFileEvidence.checked(root, ".state/state/market-publish.lock"))) {
                    var current = packages(guard.checked(), scope);
                    return delete(guard, current, args);
                }
            } catch (IOException failure) { throw new IllegalArgumentException("本地文件操作失败：" + failure.getMessage(), failure); }
        });
    }

    private record Selection(Map<String, Object> item, List<String> key, Set<String> identities, String path, Map<String, List<Number>> files) {}

    private static final class Group {
        final String path;
        final List<String> key;
        final Set<String> identities = new TreeSet<>();
        Map<String, Object> description;
        Group(String path, String scope, Map<String, Object> descriptor) {
            this.path = path;
            String period = (String) descriptor.get("period");
            var range = CatalogManifest.bounds(period);
            this.key = List.of(scope, range.kind().equals("day") ? range.start().toString() : range.kind() + ":" + period);
        }

        Selection observe(Map<String, List<Number>> batchObserved, LocalMaintenance policy) {
            String name = Path.of(path).getFileName().toString();
            List<String> payload = new ArrayList<>(List.of(path));
            List<String> stages = new ArrayList<>(), candidates = new ArrayList<>();
            for (String id : identities) {
                payload.add(".state/history/" + id + "/" + name);
                stages.add(".state/staging/" + id + "/" + name);
            }
            candidates.addAll(0, stages);
            candidates.addAll(0, payload);
            var observed = subset(batchObserved, candidates);
            var data = subset(observed, payload);
            if (data.isEmpty()) return null;
            var evidence = Map.of("path", path, "key", key, "description", description, "identities", List.copyOf(identities),
                    "data", data, "staging", subset(observed, stages));
            @SuppressWarnings("unchecked")
            var preview = (List<Map<String, Object>>) policy.localPreview(Map.of("rows", List.of(evidence)));
            @SuppressWarnings("unchecked") var item = (Map<String, Object>) preview.get(0).get("item");
            return new Selection(item, key, identities, path, observed);
        }

        List<String> candidatePaths() {
            String name = Path.of(path).getFileName().toString();
            var candidates = new ArrayList<String>(1 + identities.size() * 2);
            candidates.add(path);
            for (String id : identities) {
                candidates.add(".state/history/" + id + "/" + name);
                candidates.add(".state/staging/" + id + "/" + name);
            }
            return candidates;
        }

        static Map<String, List<Number>> subset(Map<String, List<Number>> files, List<String> paths) {
            var selected = new LinkedHashMap<String, List<Number>>();
            for (String path : paths) if (files.containsKey(path)) selected.put(path, files.get(path));
            return selected;
        }
    }

    private static Map<String, Object> description(Map<String, Object> body) {
        var description = new LinkedHashMap<String, Object>();
        for (String name : List.of("period_kind", "period", "start_date", "end_date")) description.put(name, body.get(name));
        return description;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Selection> packages(Path root, String scope) throws IOException {
        var groups = new LinkedHashMap<String, Group>();
        String db = database(root);
        var entries = (List<Map<String, Object>>) inventory.inventoryEntries(Map.of(
                "path", db, "latest", false, "scope", scope));
        for (var entry : entries) {
            try {
                String entryScope = CatalogManifest.requireScope(entry);
                boolean supported = Integer.valueOf(2).equals(entry.get("schema_version"))
                        || market.supportsScope(entryScope)
                        || registry.hasScope(db, entryScope);
                EntryContract.validate(entry, supported);
            } catch (IllegalArgumentException invalid) { continue; }
            String path = (String) entry.get("file");
            String entryScope = CatalogManifest.requireScope(entry);
            var group = groups.computeIfAbsent(path, key -> new Group(path, entryScope, entry));
            group.identities.add((String) entry.get("info_hash"));
            group.description = description(entry);
        }
        var snap = catalog.scan(Map.of("root", root.toString(), "scope", scope, "readonly", true));
        for (var body : (List<Map<String, Object>>) snap.get("packages")) {
            String path = (String) body.get("file");
            var group = groups.computeIfAbsent(path, key -> new Group(path, scope, body));
            if (group.description == null) group.description = description(body);
        }
        var allCandidates = new LinkedHashSet<String>();
        for (var group : groups.values()) {
            allCandidates.addAll(group.candidatePaths());
        }
        Map<String, List<Number>> batchObserved = allCandidates.isEmpty()
                ? Map.of()
                : files.observeBatch(root, List.copyOf(allCandidates), null, null, null, null).observed();
        var observed = new ArrayList<Selection>();
        for (var group : groups.values()) {
            var plan = group.observe(batchObserved, policy);
            if (plan != null) observed.add(plan);
        }
        observed.sort(java.util.Comparator.<Selection, String>comparing(row -> (String)row.item().get("period")).reversed());
        var selected = new LinkedHashMap<String, Selection>();
        for (var plan : observed) selected.put((String) plan.item().get("id"), plan);
        return selected;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> delete(WorkerRoot guard, Map<String, Selection> plans, Map<String, Object> args) throws IOException {
        Path root = guard.checked();
        var selected = (List<String>) policy.localSelect(Map.of("ids", args.get("ids"), "observed", List.copyOf(plans.keySet())));
        var keys = new LinkedHashSet<List<String>>();
        var identities = new TreeSet<String>();
        var paths = new LinkedHashSet<String>();
        var observed = new LinkedHashMap<String, List<Number>>();
        for (String choice : selected) {
            Selection plan = plans.get(choice);
            keys.add(plan.key()); identities.addAll(plan.identities()); paths.add(plan.path()); observed.putAll(plan.files());
        }
        var states = new ArrayList<>(DownloadManagement.workStates());
        states.addAll(List.of("validating", "moving"));
        Object rows = SqliteAccess.transaction(database(root), true, connection -> {
            var active = new ArrayList<Map<String, Object>>();
            try (var statement = connection.prepareStatement("""
                    SELECT status, json_extract(body,'$.entry.file') FROM tasks
                    WHERE status IN (SELECT value FROM json_each(?))
                    AND json_extract(body,'$.entry.file') IN (SELECT value FROM json_each(?))
                    """)) {
                statement.setString(1, mapper.writeValueAsString(states));
                statement.setString(2, mapper.writeValueAsString(paths));
                try (var results = statement.executeQuery()) {
                    while (results.next()) active.add(Map.of("status", results.getString(1), "file", results.getString(2)));
                }
            }
            return active;
        });
        policy.localCheckBusy(Map.of("paths", List.copyOf(paths), "identities", List.copyOf(identities),
                "rows", rows, "verifying", args.getOrDefault("verifying", List.of()), "moving", args.getOrDefault("moving", List.of())));
        var retired = new ArrayList<String>();
        var result = new LinkedHashMap<String, Object>();
        boolean cleaned = torrents.commit((String) args.get("session"), guard.checked(), identities, retired, () -> {
            try {
                // Resume data may be replaced by libtorrent right up to detachment. Observe it
                // only after the writer is frozen. Payload and staging stamps stay unchanged.
                for (String id : identities) {
                    String relative = ".state/state/" + id + ".fastresume";
                    var stamp = LocalFileEvidence.stamp(LocalFileEvidence.checked(guard.checked(), relative));
                    if (stamp != null) observed.put(relative, stamp);
                }
                var records = observed.entrySet().stream().map(e -> List.of(e.getKey(), e.getValue())).toList();
                return files.remove(root, guard, Map.of("files", records, "keys", List.copyOf(keys),
                        "identities", List.copyOf(identities)));
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        });
        result.put("deleted", selected.size());
        if (!cleaned) result.put("cleanup_pending", true);
        // Invalidate seed candidates even when the current worker has no native session.
        result.put("retired", retired);
        result.put("invalidated", identities);
        return result;
    }

    private static String database(Path root) throws IOException {
        return LocalFileEvidence.checked(root, ".state/state/index.sqlite3").toString();
    }
}
