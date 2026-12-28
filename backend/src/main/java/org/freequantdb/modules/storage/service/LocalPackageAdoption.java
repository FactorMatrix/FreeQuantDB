package org.freequantdb.modules.storage.service;

import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.infrastructure.metainfo.MagnetParser;
import org.freequantdb.infrastructure.metainfo.TorrentJobs;
import org.freequantdb.infrastructure.metainfo.TorrentValidation;
import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.storage.model.EntryContract;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;
import org.freequantdb.modules.storage.repository.InventoryVerificationStorage;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;

/**
 * Unified local package discovery, cryptographic verification, and SQLite {@code active}
 * adoption independent of BitTorrent downloading or seeding.
 *
 * <p>Every local Parquet file (whether from BT download, SMB share, manual copy, or local
 * generation) passes through the exact same verification cache and adoption pipeline keyed
 * strictly by canonical {@code scope}.
 */
@Service
public class LocalPackageAdoption {
    public enum Status { ADOPTED, CACHED, MISSING, SKIPPED, INVALID }

    public record PackageOutcome(
            Status status,
            String scope,
            String descriptorPath,
            String period,
            String infoHash,
            String reason,
            String detail,
            long durationMs) {
        public boolean failed() { return status == Status.INVALID; }
    }

    public record BatchResult(
            int adopted,
            int cached,
            int missing,
            int skipped,
            int invalidated,
            List<PackageOutcome> failures,
            long durationMs) {
        public boolean changed() { return adopted > 0 || invalidated > 0; }
    }

    private final LocalCatalogFiles catalog;
    private final InventoryQueryStorage inventory;
    private final InventoryVerificationStorage verificationStorage;
    private final SnapshotFiles snapshots;

    /** Coalesce concurrent adoption attempts for the same (root, descriptorPath) into one check. */
    private final ConcurrentHashMap<String, CompletableFuture<PackageOutcome>> inFlight = new ConcurrentHashMap<>();

    private final AtomicLong fullVerifications = new AtomicLong();
    private final AtomicLong cacheHits = new AtomicLong();

    public LocalPackageAdoption(
            LocalCatalogFiles catalog,
            InventoryQueryStorage inventory,
            InventoryVerificationStorage verificationStorage,
            SnapshotFiles snapshots) {
        this.catalog = catalog;
        this.inventory = inventory;
        this.verificationStorage = verificationStorage;
        this.snapshots = snapshots;
    }

    public long fullVerificationCount() { return fullVerifications.get(); }
    public long cacheHitCount() { return cacheHits.get(); }

    /**
     * Discover, verify (only on cache miss), and adopt local packages belonging to {@code scope}
     * whose natural period bounds overlap {@code [firstDate, lastDate]}.
     * Never scans unrelated scopes or periods outside the requested window.
     */
    public BatchResult adoptScopeRange(Path root, String scope, String firstDate, String lastDate)
            throws IOException {
        long startNanos = System.nanoTime();
        String validScope = CatalogManifest.validateScope(scope);
        Path realRoot = root.toRealPath();
        Path database = ensureDatabase(realRoot);
        List<String> descriptors = LocalCatalogFiles.paths(realRoot, validScope, ".parquet.json");
        if (descriptors.isEmpty()) {
            return new BatchResult(0, 0, 0, 0, 0, List.of(), elapsedMs(startNanos));
        }
        Map<String, InventoryQueryStorage.ActiveRecord> activeByFile = inventory.activeByScope(database, validScope);
        int adopted = 0, cached = 0, missing = 0, skipped = 0, invalidated = 0;
        var failures = new ArrayList<PackageOutcome>();
        for (String descriptorPath : descriptors) {
            String period = periodFromDescriptorPath(descriptorPath);
            if (!periodOverlaps(period, firstDate, lastDate)) continue;
            String dataRel = "data/" + descriptorPath.substring(0, descriptorPath.length() - 5);
            Path data = LocalFileEvidence.checked(realRoot, dataRel);
            boolean exists = Files.isRegularFile(data, LinkOption.NOFOLLOW_LINKS);
            var existingActive = activeByFile.get(dataRel);
            if (!exists) {
                if (existingActive != null) {
                    if (verificationStorage.invalidateActive(database, validScope, existingActive.day(), existingActive.hash())) {
                        invalidated++;
                    }
                }
                missing++;
                continue;
            }
            var outcome = adoptPackage(realRoot, descriptorPath, existingActive);
            switch (outcome.status()) {
                case ADOPTED -> adopted++;
                case CACHED -> cached++;
                case MISSING -> {
                    if (existingActive != null) invalidated++;
                    missing++;
                }
                case SKIPPED -> skipped++;
                case INVALID -> {
                    if (existingActive != null) invalidated++;
                    failures.add(outcome);
                }
            }
        }
        return new BatchResult(adopted, cached, missing, skipped, invalidated, List.copyOf(failures), elapsedMs(startNanos));
    }

    /** Discover, verify, and adopt all local packages within a single canonical {@code scope}. */
    public BatchResult adoptScope(Path root, String scope) throws IOException {
        return adoptScopeRange(root, scope, null, null);
    }

    /**
     * Discover, verify, and adopt all local packages across the catalog.
     * Already-verified files matching SQLite {@code active} (hash, size, mtime_ns) and immutable
     * snapshot evidence are skipped via stat-only cache hits with zero payload reads.
     */
    public BatchResult adoptAll(Path root, Predicate<Map<String, Object>> entryFilter) throws IOException {
        long startNanos = System.nanoTime();
        Path realRoot = root.toRealPath();
        Path database = ensureDatabase(realRoot);
        List<String> descriptors = LocalCatalogFiles.paths(realRoot, null, ".parquet.json");
        @SuppressWarnings("unchecked")
        var activeFiles = (Map<String, List<?>>) inventory.inventoryActiveFiles(Map.of("path", database.toString()));
        int adopted = 0, cached = 0, missing = 0, skipped = 0, invalidated = 0;
        var failures = new ArrayList<PackageOutcome>();
        for (String descriptorPath : descriptors) {
            if (Thread.currentThread().isInterrupted()) break;
            String dataRel = "data/" + descriptorPath.substring(0, descriptorPath.length() - 5);
            Path data = LocalFileEvidence.checked(realRoot, dataRel);
            boolean exists = Files.isRegularFile(data, LinkOption.NOFOLLOW_LINKS);
            var activeTuple = activeFiles.get(dataRel);
            if (!exists) {
                if (activeTuple != null) {
                    var outcome = adoptPackage(realRoot, descriptorPath);
                    if (outcome.status() == Status.MISSING) invalidated++;
                }
                missing++;
                continue;
            }
            if (entryFilter != null) {
                Map<String, Object> descriptor;
                try {
                    descriptor = catalog.visiblePackage(realRoot, descriptorPath);
                } catch (IOException | IllegalArgumentException e) {
                    failures.add(new PackageOutcome(Status.INVALID, safeScope(descriptorPath), descriptorPath,
                            periodFromDescriptorPath(descriptorPath), null, "data_invalid", e.getMessage(), 0));
                    continue;
                }
                if (descriptor == null) {
                    skipped++;
                    continue;
                }
                var candidate = buildEntry(descriptor);
                if (candidate == null || !entryFilter.test(candidate)) {
                    skipped++;
                    continue;
                }
            }
            var outcome = adoptPackage(realRoot, descriptorPath);
            switch (outcome.status()) {
                case ADOPTED -> adopted++;
                case CACHED -> cached++;
                case MISSING -> {
                    if (activeTuple != null) invalidated++;
                    missing++;
                }
                case SKIPPED -> skipped++;
                case INVALID -> {
                    if (activeTuple != null) invalidated++;
                    failures.add(outcome);
                }
            }
        }
        return new BatchResult(adopted, cached, missing, skipped, invalidated, List.copyOf(failures), elapsedMs(startNanos));
    }

    /** Seeding convenience wrapper returning legacy issue map format when sharing is explicitly started. */
    public List<Map<String, Object>> adoptForSeeding(Path root, Predicate<Map<String, Object>> entryFilter) {
        try {
            var batch = adoptAll(root, entryFilter);
            var issues = new ArrayList<Map<String, Object>>(batch.failures().size());
            for (var failure : batch.failures()) {
                var issue = new LinkedHashMap<String, Object>();
                issue.put("path", failure.descriptorPath());
                issue.put("scope", failure.scope());
                issue.put("reason", failure.reason());
                if (failure.detail() != null) issue.put("detail", failure.detail());
                issues.add(issue);
            }
            return issues;
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /** Adopt a single catalog package, coalescing concurrent calls on the same file. */
    public PackageOutcome adoptPackage(Path root, String descriptorPath) throws IOException {
        return adoptPackage(root.toRealPath(), descriptorPath, null);
    }

    private PackageOutcome adoptPackage(
            Path realRoot, String descriptorPath, InventoryQueryStorage.ActiveRecord preloadedActive)
            throws IOException {
        String key = realRoot + "|" + descriptorPath;
        var mine = new CompletableFuture<PackageOutcome>();
        var existing = inFlight.putIfAbsent(key, mine);
        if (existing != null) {
            try {
                return existing.join();
            } catch (CompletionException error) {
                if (error.getCause() instanceof IOException io) throw io;
                if (error.getCause() instanceof RuntimeException rt) throw rt;
                throw new IOException("Concurrent local package adoption failed", error.getCause());
            }
        }
        try {
            PackageOutcome outcome = adoptSingle(realRoot, descriptorPath, preloadedActive);
            mine.complete(outcome);
            return outcome;
        } catch (Throwable error) {
            mine.completeExceptionally(error);
            if (error instanceof IOException io) throw io;
            if (error instanceof RuntimeException rt) throw rt;
            throw new IOException(error);
        } finally {
            inFlight.remove(key, mine);
        }
    }

    private PackageOutcome adoptSingle(
            Path realRoot, String descriptorPath, InventoryQueryStorage.ActiveRecord preloadedActive)
            throws IOException {
        long startNanos = System.nanoTime();
        Path database = ensureDatabase(realRoot);
        Map<String, Object> descriptor;
        try {
            descriptor = catalog.visiblePackage(realRoot, descriptorPath);
        } catch (IOException | IllegalArgumentException e) {
            return new PackageOutcome(Status.INVALID, safeScope(descriptorPath), descriptorPath,
                    periodFromDescriptorPath(descriptorPath), null, "descriptor_invalid", e.getMessage(),
                    elapsedMs(startNanos));
        }
        if (descriptor == null) {
            return new PackageOutcome(Status.SKIPPED, safeScope(descriptorPath), descriptorPath,
                    periodFromDescriptorPath(descriptorPath), null, "descriptor_missing", null,
                    elapsedMs(startNanos));
        }

        String scope = CatalogManifest.requireScope(descriptor);
        String period = (String) descriptor.get("period");
        var bounds = CatalogManifest.bounds(period);
        String dayKey = "day".equals(bounds.kind())
                ? bounds.start().toString()
                : bounds.kind() + ":" + period;
        String dataRel = (String) descriptor.get("file");
        Path data = LocalFileEvidence.checked(realRoot, dataRel);

        var activeRecord = preloadedActive != null
                ? preloadedActive
                : inventory.activeForScopeDay(database, scope, dayKey);

        var before = LocalFileEvidence.stamp(data);
        if (before == null) {
            if (activeRecord != null) {
                verificationStorage.invalidateActive(database, scope, dayKey, activeRecord.hash());
            }
            return new PackageOutcome(Status.MISSING, scope, descriptorPath, period, null,
                    "local_missing", null, elapsedMs(startNanos));
        }
        long actualSize = before.get(2).longValue();
        long actualMtime = before.get(3).longValue();

        long expectedSize = descriptor.get("size_bytes") instanceof Number n ? n.longValue() : -1L;
        String magnet = descriptor.get("magnet") instanceof String m && !m.isBlank() ? m : null;
        String expectedSha256 = descriptor.get("sha256") instanceof String s && !s.isBlank()
                ? s.toLowerCase(Locale.ROOT)
                : null;
        boolean hasMagnet = magnet != null;
        if (!hasMagnet && expectedSha256 == null) {
            return new PackageOutcome(Status.SKIPPED, scope, descriptorPath, period, null,
                    "no_verification_digest", "Descriptor provides neither magnet nor sha256",
                    elapsedMs(startNanos));
        }

        String expectedId;
        try {
            expectedId = hasMagnet ? MagnetParser.parse(magnet).identity() : expectedSha256.substring(0, 40);
        } catch (IllegalArgumentException badMagnet) {
            return new PackageOutcome(Status.INVALID, scope, descriptorPath, period, null,
                    "invalid_magnet", badMagnet.getMessage(), elapsedMs(startNanos));
        }

        // Fast-path cache check: 0 payload bytes read when SQLite active + expected SHA-256 + immutable snapshot + btmeta match.
        if (isCacheValid(realRoot, data, activeRecord, expectedId, expectedSha256, expectedSize, actualSize, actualMtime, hasMagnet)) {
            cacheHits.incrementAndGet();
            return new PackageOutcome(Status.CACHED, scope, descriptorPath, period, expectedId,
                    null, null, elapsedMs(startNanos));
        }

        // Size pre-check fails fast without reading the file payload.
        if (expectedSize > 0 && actualSize != expectedSize) {
            invalidateIfStale(database, scope, dayKey, activeRecord, actualSize, actualMtime, expectedId);
            return new PackageOutcome(Status.INVALID, scope, descriptorPath, period, expectedId,
                    "size_mismatch",
                    "Expected " + expectedSize + " bytes for " + dataRel + ", observed " + actualSize,
                    elapsedMs(startNanos));
        }

        // Cache miss -> perform full cryptographic verification.
        fullVerifications.incrementAndGet();

        // 1. Verify SHA-256 whenever declared by the catalog descriptor.
        if (expectedSha256 != null) {
            FileOperations.DigestedFile digested;
            try {
                digested = FileOperations.digestWithStamp(data);
            } catch (IOException changedOrUnreadable) {
                return new PackageOutcome(Status.INVALID, scope, descriptorPath, period, expectedId,
                        "file_changed_during_check", changedOrUnreadable.getMessage(), elapsedMs(startNanos));
            }
            if (!before.equals(digested.stamp()) || !before.equals(LocalFileEvidence.stamp(data))) {
                return new PackageOutcome(Status.INVALID, scope, descriptorPath, period, expectedId,
                        "file_changed_during_check", "File changed while computing SHA-256: " + dataRel,
                        elapsedMs(startNanos));
            }
            String actualSha256 = HexFormat.of().formatHex(digested.digest());
            if (!expectedSha256.equals(actualSha256)) {
                invalidateIfStale(database, scope, dayKey, activeRecord, actualSize, actualMtime, expectedId);
                return new PackageOutcome(Status.INVALID, scope, descriptorPath, period, expectedId,
                        "sha256_mismatch",
                        "SHA-256 mismatch for " + dataRel + ": expected " + expectedSha256 + ", got " + actualSha256,
                        elapsedMs(startNanos));
            }
        }

        // 2. Verify BT v1 identity and pieces whenever a magnet is declared.
        if (hasMagnet) {
            Path metaPath = LocalFileEvidence.checked(
                    realRoot, ".state/history/" + expectedId + "/" + data.getFileName() + ".btmeta");
            boolean needCreate = Files.notExists(metaPath, LinkOption.NOFOLLOW_LINKS);
            if (!needCreate) {
                try {
                    TorrentValidation.checkCached(metaPath, expectedId, data.getFileName().toString(), actualSize);
                } catch (IOException | IllegalArgumentException corruptMeta) {
                    Files.deleteIfExists(metaPath);
                    needCreate = true;
                }
            }
            if (needCreate) {
                var candidate = TorrentJobs.create(data, 256 * 1024, "FreeQuantDB");
                if (!candidate.identity().equals(expectedId)) {
                    invalidateIfStale(database, scope, dayKey, activeRecord, actualSize, actualMtime, expectedId);
                    return new PackageOutcome(Status.INVALID, scope, descriptorPath, period, expectedId,
                            "bt_identity_mismatch",
                            "BT info_hash mismatch for " + dataRel + ": expected " + expectedId
                                    + ", computed " + candidate.identity(),
                            elapsedMs(startNanos));
                }
                if (!before.equals(LocalFileEvidence.stamp(data))) {
                    return new PackageOutcome(Status.INVALID, scope, descriptorPath, period, expectedId,
                            "file_changed_during_check", "File changed while verifying BT identity: " + dataRel,
                            elapsedMs(startNanos));
                }
                FileOperations.writeAtomic(metaPath, candidate.bytes(), false);
            } else {
                boolean pieceOk = TorrentJobs.verify(data, TorrentValidation.readMetadata(metaPath));
                if (!pieceOk) {
                    invalidateIfStale(database, scope, dayKey, activeRecord, actualSize, actualMtime, expectedId);
                    return new PackageOutcome(Status.INVALID, scope, descriptorPath, period, expectedId,
                            "bt_piece_mismatch", "BT piece hash verification failed for " + dataRel,
                            elapsedMs(startNanos));
                }
            }
        }

        // 3. Final TOCTOU check before committing to SQLite active.
        var after = LocalFileEvidence.stamp(data);
        if (after == null || !before.equals(after)) {
            return new PackageOutcome(Status.INVALID, scope, descriptorPath, period, expectedId,
                    "file_changed_during_check", "File changed before adoption commit: " + dataRel,
                    elapsedMs(startNanos));
        }

        // 4. Build canonical scope-keyed inventory entry and atomically activate.
        Map<String, Object> entry = buildEntry(descriptor);
        if (entry == null) {
            return new PackageOutcome(Status.SKIPPED, scope, descriptorPath, period, expectedId,
                    "no_verification_digest", null, elapsedMs(startNanos));
        }
        // If an older active row pointed to a different hash and the catalog descriptor moved to expectedId,
        // clear the superseded active pointer before committing so re-adopting any verified revision succeeds.
        if (activeRecord != null && !expectedId.equals(activeRecord.hash())) {
            verificationStorage.invalidateActive(database, scope, dayKey, activeRecord.hash());
        }
        String verificationMethod = expectedSha256 != null ? "full" : "bt";
        snapshots.acceptAdopted(realRoot, entry, data, actualSize, hasMagnet, verificationMethod, expectedSha256);
        return new PackageOutcome(Status.ADOPTED, scope, descriptorPath, period, expectedId,
                null, null, elapsedMs(startNanos));
    }

    private boolean isCacheValid(
            Path realRoot,
            Path data,
            InventoryQueryStorage.ActiveRecord active,
            String expectedId,
            String expectedSha256,
            long expectedSize,
            long actualSize,
            long actualMtime,
            boolean hasMagnet) throws IOException {
        if (active == null) return false;
        if (!expectedId.equals(active.hash())) return false;
        if (expectedSha256 != null && !expectedSha256.equalsIgnoreCase(active.sha256())) return false;
        if (expectedSize > 0 && expectedSize != actualSize) return false;
        if (active.size() != actualSize || active.modified() != actualMtime) return false;
        Path immutable = LocalFileEvidence.checked(
                realRoot, ".state/history/" + expectedId + "/" + data.getFileName());
        var immutableStamp = LocalFileEvidence.stamp(immutable);
        if (immutableStamp == null
                || immutableStamp.get(2).longValue() != actualSize
                || immutableStamp.get(3).longValue() != actualMtime) {
            return false;
        }
        if (hasMagnet) {
            Path meta = LocalFileEvidence.checked(
                    realRoot, ".state/history/" + expectedId + "/" + data.getFileName() + ".btmeta");
            if (!Files.isRegularFile(meta, LinkOption.NOFOLLOW_LINKS)) return false;
        }
        return true;
    }

    private void invalidateIfStale(
            Path database,
            String scope,
            String dayKey,
            InventoryQueryStorage.ActiveRecord active,
            long actualSize,
            long actualMtime,
            String expectedId) {
        if (active == null) return;
        if (!Objects.equals(active.hash(), expectedId)
                || active.size() != actualSize
                || active.modified() != actualMtime) {
            verificationStorage.invalidateActive(database, scope, dayKey, active.hash());
        } else {
            // Even if size/mtime happened to collide, cryptographic verification explicitly failed.
            verificationStorage.invalidateActive(database, scope, dayKey, active.hash());
        }
    }

    /**
     * Construct a canonical scope-keyed sparse inventory entry directly from a catalog package
     * descriptor, supporting both magnet-backed and local SHA-256-only packages without any
     * market-specific assumptions or BitTorrent module dependencies.
     */
    public static Map<String, Object> buildEntry(Map<String, Object> descriptor) {
        String scope = CatalogManifest.requireScope(descriptor);
        String period = (String) descriptor.get("period");
        String freq = descriptor.get("frequency") instanceof String f ? f : "";
        String magnet = descriptor.get("magnet") instanceof String m && !m.isBlank() ? m : null;
        String sha256 = descriptor.get("sha256") instanceof String s && !s.isBlank()
                ? s.toLowerCase(Locale.ROOT)
                : null;
        if (magnet == null && sha256 == null) return null;
        String infoHash = magnet != null ? MagnetParser.parse(magnet).identity() : sha256.substring(0, 40);
        var range = CatalogManifest.bounds(period);
        String start = range.start().toString();
        var row = new LinkedHashMap<String, Object>();
        row.put("dataset", scope);
        row.put("frequency", freq);
        row.put("scope", scope);
        row.put("period", period);
        row.put("period_kind", range.kind());
        row.put("trading_date", start);
        row.put("start_date", start);
        row.put("end_date", range.end().toString());
        row.put("file", "data/" + CatalogManifest.filePath(scope, period));
        row.put("magnet", magnet);
        row.put("info_hash", infoHash);
        row.put("size", descriptor.get("size_bytes"));
        row.put("sha256", magnet != null ? null : sha256);
        for (String field : List.of("rows", "symbols", "timezone", "source", "license", "synthetic", "published_at"))
            row.put(field, null);
        row.put("schema_version", 2);
        row.put("format_version", 2);
        row.put("version", 1);
        row.put("torrent_format", "v1");
        row.put("trading_days", List.of());
        row.put("daily_sources", Map.of());
        row.put("day_groups", Map.of());
        row.put("schema_hash", "");
        row.put("complete", false);
        row.put("as_of", "");
        if (magnet != null) EntryContract.validateMagnet(row);
        return row;
    }

    public static String formatFailures(List<PackageOutcome> failures) {
        if (failures == null || failures.isEmpty()) return null;
        var first = failures.get(0);
        String detail = first.detail() != null && !first.detail().isBlank()
                ? first.detail()
                : first.descriptorPath() + " (" + first.reason() + ")";
        if (failures.size() == 1) {
            return "Local package verification failed [" + first.reason() + "]: " + detail;
        }
        return "Local package verification failed for " + failures.size() + " packages ["
                + first.reason() + "]: " + detail;
    }

    private static Path ensureDatabase(Path realRoot) throws IOException {
        Path database = LocalFileEvidence.checked(realRoot, ".state/state/index.sqlite3");
        if (!Files.isRegularFile(database)) {
            SqliteAccess.initialize(database.toString());
        }
        return database;
    }

    private static String periodFromDescriptorPath(String descriptorPath) {
        int slash = descriptorPath.lastIndexOf('/');
        String name = slash >= 0 ? descriptorPath.substring(slash + 1) : descriptorPath;
        return name.endsWith(".parquet.json") ? name.substring(0, name.length() - 13) : name;
    }

    private static boolean periodOverlaps(String period, String firstDate, String lastDate) {
        if ((firstDate == null || firstDate.isBlank()) && (lastDate == null || lastDate.isBlank())) return true;
        try {
            var bounds = CatalogManifest.bounds(period);
            String start = bounds.start().toString();
            String end = bounds.end().toString();
            if (firstDate != null && !firstDate.isBlank() && end.compareTo(firstDate) < 0) return false;
            if (lastDate != null && !lastDate.isBlank() && start.compareTo(lastDate) > 0) return false;
            return true;
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    private static String safeScope(String descriptorPath) {
        try { return CatalogManifest.scopeOfPackage(descriptorPath); }
        catch (IllegalArgumentException ignored) { return ""; }
    }

    private static long elapsedMs(long startNanos) {
        return Math.max(0L, (System.nanoTime() - startNanos) / 1_000_000L);
    }
}
