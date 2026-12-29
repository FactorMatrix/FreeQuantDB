package org.freequantdb.modules.transfer.service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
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
 * <p>Used identically for both locally aggregated archives and BitTorrent-downloaded archives.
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
                if (!isParentVerifiedActive(realRoot, database, scope, parentPeriod, parentHash)) {
                    return CleanupResult.skipped("parent_not_verified_active");
                }

                // Collect busy download paths and identities so we never touch active transfers.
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
                    var bounds = CatalogManifest.bounds(childPeriod);
                    String dayKey = "day".equals(bounds.kind())
                            ? bounds.start().toString()
                            : bounds.kind() + ":" + childPeriod;
                    var group = groups.computeIfAbsent(
                            fileRel, k -> new ChildGroup(fileRel, childPeriod, List.of(scope, dayKey)));
                    group.identities.add(childId);
                }

                // Also inspect active pointers directly in case any active child had a stale entry mismatch.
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

                // Filter out any busy groups and collect files/keys/identities to remove atomically.
                var trackedPaths = new LinkedHashSet<String>();
                var keys = new LinkedHashSet<List<String>>();
                var identities = new TreeSet<String>();
                var observed = new LinkedHashMap<String, List<Number>>();
                int trackedGroupCount = 0;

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
                    trackedPaths.add(group.fileRel);
                    String fileName = Path.of(group.fileRel).getFileName().toString();
                    var candidates = new ArrayList<String>();
                    candidates.add(group.fileRel);
                    for (String id : group.identities) {
                        candidates.add(".state/history/" + id + "/" + fileName);
                        candidates.add(".state/history/" + id + "/" + fileName + ".btmeta");
                        candidates.add(".state/staging/" + id + "/" + fileName);
                    }
                    var foundFiles = LocalRemovalFiles.observeGroup(realRoot, candidates);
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
                        cleanupEmptyIdentityDirs(realRoot, identities);
                    } catch (RuntimeException deferred) {
                        LOG.log(Level.WARNING,
                                "Deferred redundant child cleanup for " + scope + "/" + parentPeriod + ": "
                                        + deferred.getMessage());
                    }
                }

                // 2. Remove any unregistered orphan child .parquet files on disk strictly covered by parentPeriod.
                int removedOrphans = 0;
                for (Path diskChild : LocalArchiveAggregator.findDiskChildFiles(realRoot, scope, parentPeriod)) {
                    String rel = realRoot.relativize(diskChild.toAbsolutePath().normalize())
                            .toString()
                            .replace('\\', '/');
                    if (trackedPaths.contains(rel) || busyPaths.contains(rel)) continue;
                    if (Files.deleteIfExists(diskChild)) {
                        removedOrphans++;
                    }
                }

                // 3. Remove empty month subdirectories under a verified yearly archive.
                if (parentPeriod.length() == 4) {
                    cleanupEmptyMonthDirs(realRoot, scope, parentPeriod);
                }

                return new CleanupResult(removedTracked, removedOrphans, List.copyOf(retired), null);
            }
        } catch (IOException | RuntimeException error) {
            LOG.log(Level.WARNING,
                    "Redundant child cleanup failed for " + scope + "/" + parentPeriod + ": " + error.getMessage(),
                    error);
            return CleanupResult.skipped("error: " + error.getMessage());
        }
    }

    private boolean isParentVerifiedActive(
            Path realRoot, Path database, String scope, String parentPeriod, String parentHash) throws IOException {
        var bounds = CatalogManifest.bounds(parentPeriod);
        String dayKey = bounds.kind() + ":" + parentPeriod;
        var active = inventory.activeForScopeDay(database, scope, dayKey);
        if (active == null || !parentHash.equals(active.hash())) {
            return false;
        }
        Path visible = LocalFileEvidence.checked(realRoot, active.file());
        var visibleStamp = LocalFileEvidence.stamp(visible);
        if (visibleStamp == null
                || visibleStamp.get(2).longValue() != active.size()
                || visibleStamp.get(3).longValue() != active.modified()) {
            return false;
        }
        Path immutable = LocalFileEvidence.checked(
                realRoot, ".state/history/" + parentHash + "/" + visible.getFileName());
        var immutableStamp = LocalFileEvidence.stamp(immutable);
        return immutableStamp != null
                && immutableStamp.get(2).longValue() == active.size()
                && immutableStamp.get(3).longValue() == active.modified();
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

    private static void cleanupEmptyIdentityDirs(Path realRoot, Set<String> identities) {
        for (String id : identities) {
            for (String prefix : List.of(".state/history/", ".state/staging/")) {
                try {
                    Path dir = LocalFileEvidence.checked(realRoot, prefix + id);
                    if (Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS)) {
                        Files.deleteIfExists(dir);
                    }
                } catch (DirectoryNotEmptyException ignored) {
                    // Keep if other files still live in the directory.
                } catch (IOException | IllegalArgumentException ignored) {
                    // Best-effort empty directory cleanup.
                }
            }
        }
    }

    private static void cleanupEmptyMonthDirs(Path realRoot, String scope, String year) {
        try {
            Path yearDir = LocalFileEvidence.checked(realRoot, "data/" + scope + "/" + year);
            if (!Files.isDirectory(yearDir, LinkOption.NOFOLLOW_LINKS)) return;
            try (var children = Files.list(yearDir)) {
                for (Path child : children.toList()) {
                    if (!Files.isDirectory(child, LinkOption.NOFOLLOW_LINKS)) continue;
                    String name = child.getFileName().toString();
                    if (!name.matches("[0-9]{2}")) continue;
                    try {
                        Files.deleteIfExists(child);
                    } catch (DirectoryNotEmptyException ignored) {
                        // Still holds files; leave untouched.
                    }
                }
            }
        } catch (IOException | IllegalArgumentException ignored) {
            // Best-effort empty directory cleanup.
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
