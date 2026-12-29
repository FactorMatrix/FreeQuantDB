package org.freequantdb.modules.transfer.service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.infrastructure.sqlite.RootFileLock;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.infrastructure.torrent.LocalTorrentRemoval;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.download.api.DownloadTaskApi;
import org.freequantdb.modules.download.service.DownloadManagement;
import org.freequantdb.modules.storage.api.InventoryReadApi;
import org.freequantdb.modules.storage.model.EntryContract;
import org.freequantdb.modules.storage.service.LocalArchiveAggregator;
import org.freequantdb.modules.storage.service.LocalRemovalFiles;
import org.springframework.stereotype.Service;

/**
 * Safely retires and removes redundant lower-granularity child packages (daily/monthly) ONLY AFTER
 * their covering parent archive (monthly/yearly) is verified, atomically installed, registered as
 * {@code active} in SQLite, and handed off to seeding.
 *
 * <p>All data-directory file checks, staging renames, orphan scans, unlinks, and empty directory
 * cleanups execute via {@link LocalRemovalFiles}'s unified data-side {@code storage.remove_batch}
 * pipeline (local or remote data host), while SQLite and {@code .fastresume} operations run on the
 * main service.
 */
@Service
public class RedundantArchiveCleanup {
    private static final Logger LOG = Logger.getLogger(RedundantArchiveCleanup.class.getName());

    public record CleanupResult(
            int removedTracked,
            int removedOrphans,
            List<String> retiredIdentities,
            String skippedReason) {
        public boolean cleaned() {
            return removedTracked > 0 || removedOrphans > 0 || !retiredIdentities.isEmpty();
        }

        static CleanupResult skipped(String reason) {
            return new CleanupResult(0, 0, List.of(), reason);
        }
    }

    private final InventoryReadApi inventory;
    private final DownloadTaskApi tasks;
    private final LocalRemovalFiles removals;
    private final LocalTorrentRemoval torrents;

    public RedundantArchiveCleanup(
            InventoryReadApi inventory,
            DownloadTaskApi tasks,
            LocalRemovalFiles removals,
            LocalTorrentRemoval torrents) {
        this.inventory = inventory;
        this.tasks = tasks;
        this.removals = removals;
        this.torrents = torrents;
    }

    /**
     * Batch-scan all active parent archives in ONE data-side call and run transactional child
     * cleanup only for parents that actually have tracked children, orphan disk files, or empty
     * month directories. Avoids N separate SSH round-trips when hundreds of parent archives are
     * already clean.
     */
    @SuppressWarnings("unchecked")
    public int cleanupCoveredChildrenBatch(
            Path root,
            String sessionId,
            List<Map<String, Object>> parentEntries,
            java.util.function.Consumer<Map<String, Object>> onProgress) {
        if (parentEntries == null || parentEntries.isEmpty()) return 0;
        if (parentEntries.size() == 1) {
            var res = cleanupCoveredChildren(root, sessionId, parentEntries.get(0));
            return res.removedTracked() + res.removedOrphans();
        }
        try {
            Path realRoot = root.toRealPath();
            Path database = LocalFileEvidence.checked(realRoot, ".state/state/index.sqlite3");
            if (!Files.isRegularFile(database)) return 0;

            var busyPaths = new HashSet<String>();
            var busyIds = new HashSet<String>();
            collectBusyTransfers(database.toString(), busyPaths, busyIds);

            var entriesByScope = new LinkedHashMap<String, List<Map<String, Object>>>();
            var activeByScopeCache = new LinkedHashMap<String, Map<String, org.freequantdb.modules.storage.repository.InventoryQueryStorage.ActiveRecord>>();
            var activeByScopeDayCache = new LinkedHashMap<String, Map<String, org.freequantdb.modules.storage.repository.InventoryQueryStorage.ActiveRecord>>();

            var parentRequests = new ArrayList<Map<String, Object>>();
            var entryByKey = new LinkedHashMap<String, Map<String, Object>>();
            var sqliteActionableKeys = new LinkedHashSet<String>();

            for (int i = 0; i < parentEntries.size(); i++) {
                var parentEntry = parentEntries.get(i);
                if (parentEntry == null || parentEntry.isEmpty()) continue;
                String scope;
                String parentPeriod;
                String parentHash;
                try {
                    scope = CatalogManifest.requireScope(parentEntry);
                    parentPeriod = (String) parentEntry.get("period");
                    parentHash = EntryContract.storageId(parentEntry);
                } catch (IllegalArgumentException bad) {
                    continue;
                }
                if (parentPeriod == null || (parentPeriod.length() != 4 && parentPeriod.length() != 6)) continue;
                if (!EntryContract.isValidStorageIdentity(parentHash)) continue;

                var activeByFile = activeByScopeCache.computeIfAbsent(scope, s -> inventory.activeByScope(database, s));
                var activeByDay = activeByScopeDayCache.computeIfAbsent(scope, s -> {
                    var m = new LinkedHashMap<String, org.freequantdb.modules.storage.repository.InventoryQueryStorage.ActiveRecord>();
                    for (var rec : activeByFile.values()) m.put(rec.day(), rec);
                    return m;
                });

                var bounds = CatalogManifest.bounds(parentPeriod);
                String dayKey = bounds.kind() + ":" + parentPeriod;
                var parentActive = activeByDay.get(dayKey);
                if (parentActive == null || !parentHash.equals(parentActive.hash())) continue;

                var scopeEntries = entriesByScope.computeIfAbsent(scope, s ->
                        (List<Map<String, Object>>) inventory.inventoryEntries(
                                Map.of("path", database.toString(), "scope", s, "latest", false)));

                var candidatePaths = new LinkedHashSet<String>();
                boolean hasActiveChild = false;
                for (var entry : scopeEntries) {
                    String childPeriod = entry.get("period") instanceof String p ? p : null;
                    if (!LocalArchiveAggregator.isStrictlyCoveredChildPeriod(parentPeriod, childPeriod)) continue;
                    String childId = EntryContract.storageId(entry);
                    if (childId == null || parentHash.equals(childId) || busyIds.contains(childId)) continue;
                    String fileRel = entry.get("file") instanceof String f ? f : null;
                    if (fileRel == null || fileRel.isBlank() || busyPaths.contains(fileRel)) continue;
                    String fileName = Path.of(fileRel).getFileName().toString();
                    candidatePaths.add(fileRel);
                    candidatePaths.add(".state/history/" + childId + "/" + fileName);
                    candidatePaths.add(".state/history/" + childId + "/" + fileName + ".btmeta");
                    candidatePaths.add(".state/staging/" + childId + "/" + fileName);
                }
                for (var active : activeByFile.values()) {
                    String fileRel = active.file();
                    String childPeriod = periodFromFile(fileRel);
                    if (!LocalArchiveAggregator.isStrictlyCoveredChildPeriod(parentPeriod, childPeriod)) continue;
                    if (parentHash.equals(active.hash()) || busyPaths.contains(fileRel) || busyIds.contains(active.hash())) {
                        continue;
                    }
                    hasActiveChild = true;
                    String fileName = Path.of(fileRel).getFileName().toString();
                    candidatePaths.add(fileRel);
                    candidatePaths.add(".state/history/" + active.hash() + "/" + fileName);
                    candidatePaths.add(".state/history/" + active.hash() + "/" + fileName + ".btmeta");
                    candidatePaths.add(".state/staging/" + active.hash() + "/" + fileName);
                }

                String key = scope + "|" + parentPeriod + "|" + parentHash;
                entryByKey.put(key, parentEntry);
                if (hasActiveChild) {
                    sqliteActionableKeys.add(key);
                }
                String parentFileName = Path.of(parentActive.file()).getFileName().toString();
                var req = new LinkedHashMap<String, Object>();
                req.put("key", key);
                req.put("scope", scope);
                req.put("parent_period", parentPeriod);
                req.put("parent_check", Map.of(
                        "visible", parentActive.file(),
                        "immutable", ".state/history/" + parentHash + "/" + parentFileName,
                        "expected_size", parentActive.size(),
                        "expected_mtime", parentActive.modified()));
                req.put("paths", List.copyOf(candidatePaths));
                parentRequests.add(req);
            }

            if (parentRequests.isEmpty()) return 0;
            if (onProgress != null) {
                onProgress.accept(Map.of(
                        "phase", "cleaning", "done", 0, "total", parentRequests.size(), "percent", 0));
            }
            Set<String> dataSideActionable = removals.findParentsNeedingCleanup(realRoot, parentRequests, null);
            var toClean = new ArrayList<Map<String, Object>>();
            for (var entry : entryByKey.entrySet()) {
                if (dataSideActionable.contains(entry.getKey()) || sqliteActionableKeys.contains(entry.getKey())) {
                    toClean.add(entry.getValue());
                }
            }
            int removed = 0;
            for (int i = 0; i < toClean.size(); i++) {
                if (onProgress != null) {
                    int pct = (int) Math.round(i * 100.0 / toClean.size());
                    onProgress.accept(Map.of("phase", "cleaning", "done", i, "total", toClean.size(), "percent", pct));
                }
                var cleanup = cleanupCoveredChildren(root, sessionId, toClean.get(i));
                if (cleanup.cleaned()) {
                    removed += cleanup.removedTracked() + cleanup.removedOrphans();
                }
            }
            if (onProgress != null) {
                onProgress.accept(Map.of(
                        "phase", "cleaning", "done", parentRequests.size(), "total", parentRequests.size(), "percent", 100));
            }
            return removed;
        } catch (IOException | RuntimeException error) {
            if (error instanceof org.freequantdb.infrastructure.execution.RemoteExecutionException) {
                throw (org.freequantdb.infrastructure.execution.RemoteExecutionException) error;
            }
            LOG.log(Level.WARNING, "Batch redundant child cleanup failed: " + error.getMessage(), error);
            return 0;
        }
    }

    /**
     * Clean up all strictly covered child packages under {@code parentEntry} after verifying that
     * {@code parentEntry} is currently active and intact on disk.
     */
    @SuppressWarnings("unchecked")
    public CleanupResult cleanupCoveredChildren(Path root, String sessionId, Map<String, Object> parentEntry) {
        if (parentEntry == null || parentEntry.isEmpty()) {
            return CleanupResult.skipped("missing_parent_entry");
        }
        String scope;
        String parentPeriod;
        String parentHash;
        try {
            scope = CatalogManifest.requireScope(parentEntry);
            parentPeriod = (String) parentEntry.get("period");
            parentHash = EntryContract.storageId(parentEntry);
        } catch (IllegalArgumentException bad) {
            return CleanupResult.skipped("invalid_parent_entry");
        }
        if (parentPeriod == null || (parentPeriod.length() != 4 && parentPeriod.length() != 6)) {
            return CleanupResult.skipped("not_a_parent_archive");
        }
        if (!EntryContract.isValidStorageIdentity(parentHash)) {
            return CleanupResult.skipped("invalid_parent_hash");
        }

        try {
            Path realRoot = root.toRealPath();
            var guard = new WorkerRoot(realRoot);
            Path database = LocalFileEvidence.checked(realRoot, ".state/state/index.sqlite3");
            if (!Files.isRegularFile(database)) {
                return CleanupResult.skipped("database_missing");
            }
            try (var ignored = RootFileLock.acquire(
                    LocalFileEvidence.checked(realRoot, ".state/state/market-publish.lock"))) {
                var bounds = CatalogManifest.bounds(parentPeriod);
                String dayKey = bounds.kind() + ":" + parentPeriod;
                var parentActive = inventory.activeForScopeDay(database, scope, dayKey);
                if (parentActive == null || !parentHash.equals(parentActive.hash())) {
                    return CleanupResult.skipped("parent_not_verified_active");
                }
                String parentFileName = Path.of(parentActive.file()).getFileName().toString();
                var parentCheck = Map.<String, Object>of(
                        "visible", parentActive.file(),
                        "immutable", ".state/history/" + parentHash + "/" + parentFileName,
                        "expected_size", parentActive.size(),
                        "expected_mtime", parentActive.modified());

                // Collect busy download paths and identities from local SQLite.
                var busyPaths = new HashSet<String>();
                var busyIds = new HashSet<String>();
                collectBusyTransfers(database.toString(), busyPaths, busyIds);

                // 1. Discover tracked child entries in SQLite for this scope.
                var groups = new LinkedHashMap<String, ChildGroup>();
                var entries = (List<Map<String, Object>>) inventory.inventoryEntries(
                        Map.of("path", database.toString(), "scope", scope, "latest", false));
                for (var entry : entries) {
                    String childPeriod = entry.get("period") instanceof String p ? p : null;
                    if (!LocalArchiveAggregator.isStrictlyCoveredChildPeriod(parentPeriod, childPeriod)) {
                        continue;
                    }
                    String childId = EntryContract.storageId(entry);
                    if (childId == null || parentHash.equals(childId)) continue;
                    String fileRel = entry.get("file") instanceof String f ? f : null;
                    if (fileRel == null || fileRel.isBlank()) continue;
                    var childBounds = CatalogManifest.bounds(childPeriod);
                    String childDayKey = "day".equals(childBounds.kind())
                            ? childBounds.start().toString()
                            : childBounds.kind() + ":" + childPeriod;
                    var group = groups.computeIfAbsent(
                            fileRel, k -> new ChildGroup(fileRel, childPeriod, List.of(scope, childDayKey)));
                    group.identities.add(childId);
                }

                var activeByFile = inventory.activeByScope(database, scope);
                for (var active : activeByFile.values()) {
                    String fileRel = active.file();
                    String childPeriod = periodFromFile(fileRel);
                    if (!LocalArchiveAggregator.isStrictlyCoveredChildPeriod(parentPeriod, childPeriod)) {
                        continue;
                    }
                    if (parentHash.equals(active.hash())) continue;
                    var group = groups.computeIfAbsent(
                            fileRel, k -> new ChildGroup(fileRel, childPeriod, List.of(scope, active.day())));
                    group.identities.add(active.hash());
                }

                // Collect all candidate data-side paths across all eligible groups for ONE batch observe call.
                var eligibleGroups = new ArrayList<ChildGroup>();
                var candidatePaths = new LinkedHashSet<String>();
                var groupCandidates = new LinkedHashMap<String, List<String>>();
                for (var group : groups.values()) {
                    if (busyPaths.contains(group.fileRel)) continue;
                    boolean idBusy = false;
                    for (String id : group.identities) {
                        if (busyIds.contains(id)) {
                            idBusy = true;
                            break;
                        }
                    }
                    if (idBusy) continue;
                    eligibleGroups.add(group);
                    String fileName = Path.of(group.fileRel).getFileName().toString();
                    var candidates = new ArrayList<String>();
                    candidates.add(group.fileRel);
                    for (String id : group.identities) {
                        candidates.add(".state/history/" + id + "/" + fileName);
                        candidates.add(".state/history/" + id + "/" + fileName + ".btmeta");
                        candidates.add(".state/staging/" + id + "/" + fileName);
                    }
                    groupCandidates.put(group.fileRel, candidates);
                    candidatePaths.addAll(candidates);
                }

                // ONE data-side batch call checks parent integrity + stats all candidates + finds orphan disk children!
                var batchObs = removals.observeBatch(
                        realRoot,
                        List.copyOf(candidatePaths),
                        parentCheck,
                        scope,
                        parentPeriod,
                        null);
                if (!batchObs.parentOk()) {
                    return CleanupResult.skipped("parent_not_verified_active");
                }

                var trackedPaths = new LinkedHashSet<String>();
                var keys = new LinkedHashSet<List<String>>();
                var identities = new TreeSet<String>();
                var observed = new LinkedHashMap<String, List<Number>>();
                int trackedGroupCount = 0;

                for (var group : eligibleGroups) {
                    trackedPaths.add(group.fileRel);
                    var foundFiles = new LinkedHashMap<String, List<Number>>();
                    for (String rel : groupCandidates.get(group.fileRel)) {
                        var st = batchObs.observed().get(rel);
                        if (st != null) foundFiles.put(rel, st);
                    }
                    boolean isActive = activeByFile.containsKey(group.fileRel);
                    if (foundFiles.isEmpty() && !isActive) continue;

                    observed.putAll(foundFiles);
                    keys.add(group.key);
                    identities.addAll(group.identities);
                    trackedGroupCount++;
                }

                var retired = new ArrayList<String>();
                int removedTracked = 0;
                if (trackedGroupCount > 0 && (!observed.isEmpty() || !keys.isEmpty())) {
                    try {
                        torrents.commit(sessionId, realRoot, identities, retired, () -> {
                            try {
                                for (String id : identities) {
                                    String resumeRel = ".state/state/" + id + ".fastresume";
                                    var stamp = LocalFileEvidence.stamp(
                                            LocalFileEvidence.checked(guard.checked(), resumeRel));
                                    if (stamp != null) observed.put(resumeRel, stamp);
                                }
                                var records = observed.entrySet().stream()
                                        .map(e -> List.of(e.getKey(), e.getValue()))
                                        .toList();
                                return removals.remove(realRoot, guard, Map.of(
                                        "files", records,
                                        "keys", List.copyOf(keys),
                                        "identities", List.copyOf(identities)));
                            } catch (IOException failure) {
                                throw new UncheckedIOException(failure);
                            }
                        });
                        removedTracked = trackedGroupCount;
                    } catch (RuntimeException deferred) {
                        LOG.log(Level.WARNING,
                                "Deferred redundant child cleanup for " + scope + "/" + parentPeriod + ": "
                                        + deferred.getMessage());
                    }
                }

                // 2. Delete unregistered orphan child files + clean empty identity/month directories in ONE data-side call.
                var orphanFiles = new ArrayList<String>();
                for (String rel : batchObs.orphanChildren()) {
                    if (!trackedPaths.contains(rel) && !busyPaths.contains(rel)) {
                        orphanFiles.add(rel);
                    }
                }
                List<String> emptyIds = removedTracked > 0 ? List.copyOf(identities) : List.of();
                String emptyMonthScope = parentPeriod.length() == 4 ? scope : null;
                String emptyMonthYear = parentPeriod.length() == 4 ? parentPeriod : null;
                int removedOrphans = (!orphanFiles.isEmpty() || !emptyIds.isEmpty() || emptyMonthYear != null)
                        ? removals.cleanupOrphansAndDirs(
                                realRoot, orphanFiles, emptyIds, emptyMonthScope, emptyMonthYear, null)
                        : 0;

                return new CleanupResult(removedTracked, removedOrphans, List.copyOf(retired), null);
            }
        } catch (IOException | RuntimeException error) {
            if (error instanceof org.freequantdb.infrastructure.execution.RemoteExecutionException re) {
                throw re;
            }
            LOG.log(Level.WARNING,
                    "Redundant child cleanup failed for " + scope + "/" + parentPeriod + ": " + error.getMessage(),
                    error);
            return CleanupResult.skipped("error: " + error.getMessage());
        }
    }

    @SuppressWarnings("unchecked")
    private void collectBusyTransfers(String db, Set<String> busyPaths, Set<String> busyIds) {
        var busyStates = new HashSet<String>(DownloadManagement.workStates());
        busyStates.add("validating");
        busyStates.add("moving");
        var allTasks = (List<Map<String, Object>>) tasks.taskList(Map.of("path", db));
        for (var task : allTasks) {
            if (!busyStates.contains(task.get("status"))) continue;
            if (task.get("id") instanceof String id && !id.isBlank()) {
                busyIds.add(id);
            }
            if (task.get("body") instanceof Map<?, ?> body
                    && body.get("entry") instanceof Map<?, ?> entry
                    && entry.get("file") instanceof String file
                    && !file.isBlank()) {
                busyPaths.add(file);
            }
        }
    }

    private static String periodFromFile(String fileRel) {
        if (fileRel == null) return null;
        int slash = fileRel.lastIndexOf('/');
        String name = slash >= 0 ? fileRel.substring(slash + 1) : fileRel;
        return name.endsWith(".parquet") ? name.substring(0, name.length() - 8) : null;
    }

    private static final class ChildGroup {
        final String fileRel;
        final String period;
        final List<String> key;
        final Set<String> identities = new TreeSet<>();

        ChildGroup(String fileRel, String period, List<String> key) {
            this.fileRel = fileRel;
            this.period = period;
            this.key = key;
        }
    }
}
