package org.freequantdb.modules.storage.service;

import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.infrastructure.metainfo.MagnetParser;
import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.storage.model.EntryContract;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;
import org.freequantdb.modules.storage.repository.InventoryVerificationStorage;
import org.freequantdb.modules.validation.model.ValidationModels.FileVerificationRequest;
import org.freequantdb.modules.validation.model.ValidationModels.FileVerificationResult;
import org.freequantdb.modules.validation.service.FileIntegrityValidator;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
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
            String localHash,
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
    private final FileIntegrityValidator validator;

    /** Coalesce concurrent adoption attempts for the same (root, descriptorPath) into one check. */
    private final ConcurrentHashMap<String, CompletableFuture<PackageOutcome>> inFlight = new ConcurrentHashMap<>();

    public record Progress(String phase, int done, int total, String current, int adopted, int cached) {
        public Map<String, Object> toMap() {
            int percent = total > 0 ? Math.min(100, (int) Math.round(done * 100.0 / total)) : 0;
            var map = new LinkedHashMap<String, Object>();
            map.put("phase", phase);
            map.put("done", done);
            map.put("total", total);
            map.put("percent", percent);
            if (current != null && !current.isBlank()) map.put("current", current);
            map.put("adopted", adopted);
            map.put("cached", cached);
            return map;
        }
    }

    private final AtomicLong cacheHits = new AtomicLong();
    private volatile Progress activeProgress;

    public Progress activeProgress() {
        return activeProgress;
    }

    public LocalPackageAdoption(
            LocalCatalogFiles catalog,
            InventoryQueryStorage inventory,
            InventoryVerificationStorage verificationStorage,
            SnapshotFiles snapshots,
            FileIntegrityValidator validator) {
        this.catalog = catalog;
        this.inventory = inventory;
        this.verificationStorage = verificationStorage;
        this.snapshots = snapshots;
        this.validator = validator;
    }

    public long fullVerificationCount() { return validator.fullVerificationCount(); }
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
        return adoptAll(root, entryFilter, null);
    }

    public BatchResult adoptAll(
            Path root,
            Predicate<Map<String, Object>> entryFilter,
            java.util.function.Consumer<Progress> onProgress) throws IOException {
        return adoptAll(root, entryFilter, null, null, onProgress);
    }

    public BatchResult adoptAll(
            Path root,
            Predicate<Map<String, Object>> entryFilter,
            String scopeFilter,
            java.util.Set<String> granularities,
            java.util.function.Consumer<Progress> onProgress) throws IOException {
        long startNanos = System.nanoTime();
        Path realRoot = root.toRealPath();
        Path database = ensureDatabase(realRoot);
        String normalizedScope = scopeFilter == null ? "" : scopeFilter.trim().replaceAll("^/+|/+$", "");
        java.util.Set<String> allowedGranularities = granularities == null || granularities.isEmpty()
                ? null : granularities;
        List<String> descriptors = new ArrayList<>();
        for (String path : LocalCatalogFiles.paths(realRoot, null, ".parquet.json")) {
            if (!normalizedScope.isEmpty()) {
                String pkgScope = safeScope(path);
                if (!pkgScope.equals(normalizedScope) && !pkgScope.startsWith(normalizedScope + "/")) {
                    continue;
                }
            }
            if (allowedGranularities != null && !allowedGranularities.contains(periodGranularity(periodFromDescriptorPath(path)))) {
                continue;
            }
            descriptors.add(path);
        }
        descriptors.sort(LocalPackageAdoption::compareAdoptionOrder);
        @SuppressWarnings("unchecked")
        var activeFiles = (Map<String, List<?>>) inventory.inventoryActiveFiles(Map.of("path", database.toString()));
        int adopted = 0, cached = 0, missing = 0, skipped = 0, invalidated = 0;
        int total = descriptors.size();
        int done = 0;
        var failures = new ArrayList<PackageOutcome>();
        Progress initial = new Progress("adopting", 0, total, null, 0, 0);
        activeProgress = initial;
        if (onProgress != null) onProgress.accept(initial);
        try {
            for (String descriptorPath : descriptors) {
                if (Thread.currentThread().isInterrupted()) break;
                Progress step = new Progress("adopting", done, total, descriptorPath, adopted, cached);
                activeProgress = step;
                if (onProgress != null) onProgress.accept(step);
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
                    done++;
                    continue;
                }
                if (entryFilter != null) {
                    Map<String, Object> descriptor;
                    try {
                        descriptor = catalog.visiblePackage(realRoot, descriptorPath);
                    } catch (IOException | IllegalArgumentException e) {
                        failures.add(new PackageOutcome(Status.INVALID, safeScope(descriptorPath), descriptorPath,
                                periodFromDescriptorPath(descriptorPath), null, null, "data_invalid", e.getMessage(), 0));
                        done++;
                        continue;
                    }
                    if (descriptor == null) {
                        skipped++;
                        done++;
                        continue;
                    }
                    var candidate = buildEntry(descriptor);
                    if (candidate == null || !entryFilter.test(candidate)) {
                        skipped++;
                        done++;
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
                done++;
            }
        } finally {
            activeProgress = null;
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
                    periodFromDescriptorPath(descriptorPath), null, null, "descriptor_invalid", e.getMessage(),
                    elapsedMs(startNanos));
        }
        if (descriptor == null) {
            return new PackageOutcome(Status.SKIPPED, safeScope(descriptorPath), descriptorPath,
                    periodFromDescriptorPath(descriptorPath), null, null, "descriptor_missing", null,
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
            return new PackageOutcome(Status.MISSING, scope, descriptorPath, period, null, null,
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
            return new PackageOutcome(Status.SKIPPED, scope, descriptorPath, period, null, null,
                    "no_verification_digest", "Descriptor provides neither magnet nor sha256",
                    elapsedMs(startNanos));
        }

        String expectedId;
        try {
            if (hasMagnet) {
                expectedId = MagnetParser.parse(magnet).identity();
            } else if (activeRecord != null
                    && expectedSha256 != null
                    && expectedSha256.equalsIgnoreCase(activeRecord.sha256())) {
                expectedId = activeRecord.hash();
            } else {
                expectedId = EntryContract.contentIdentity(expectedSha256);
            }
        } catch (IllegalArgumentException badMagnet) {
            return new PackageOutcome(Status.INVALID, scope, descriptorPath, period, null, null,
                    "invalid_magnet", badMagnet.getMessage(), elapsedMs(startNanos));
        }
        String btInfoHash = EntryContract.isBtInfoHash(expectedId) ? expectedId : null;

        // Fast-path cache check: 0 payload bytes read when SQLite active + expected SHA-256 + immutable snapshot + btmeta match.
        if (isCacheValid(realRoot, data, activeRecord, expectedId, expectedSha256, expectedSize, actualSize, actualMtime, hasMagnet)) {
            cacheHits.incrementAndGet();
            return new PackageOutcome(Status.CACHED, scope, descriptorPath, period, btInfoHash, expectedId,
                    null, null, elapsedMs(startNanos));
        }

        // Delegate all size, SHA-256, BT v1 identity/piece, and TOCTOU verification to FileIntegrityValidator.
        FileVerificationResult verified = validator.verify(FileVerificationRequest.full(
                realRoot, data, btInfoHash, expectedSha256, expectedSize > 0 ? expectedSize : null, hasMagnet));
        if (!verified.valid()) {
            if (!"file_changed_during_check".equals(verified.reason())) {
                invalidateIfStale(database, scope, dayKey, activeRecord, actualSize, actualMtime, expectedId);
            }
            String reason = "bt_identity_mismatch".equals(verified.reason()) && expectedSha256 == null
                    ? "missing_torrent_metadata"
                    : verified.reason();
            return new PackageOutcome(Status.INVALID, scope, descriptorPath, period, btInfoHash, expectedId,
                    reason, verified.detail(), elapsedMs(startNanos));
        }

        // Build canonical scope-keyed inventory entry and atomically activate.
        Map<String, Object> entry = buildEntry(descriptor, expectedId);
        if (entry == null) {
            return new PackageOutcome(Status.SKIPPED, scope, descriptorPath, period, btInfoHash, expectedId,
                    "no_verification_digest", null, elapsedMs(startNanos));
        }
        // If an older active row pointed to a different hash and the catalog descriptor moved to expectedId,
        // clear the superseded active pointer before committing so re-adopting any verified revision succeeds.
        if (activeRecord != null && !expectedId.equals(activeRecord.hash())) {
            verificationStorage.invalidateActive(database, scope, dayKey, activeRecord.hash());
        }
        String verificationMethod = expectedSha256 != null ? "full" : "bt";
        snapshots.acceptAdopted(realRoot, entry, data, actualSize, hasMagnet, verificationMethod, expectedSha256);
        return new PackageOutcome(Status.ADOPTED, scope, descriptorPath, period, btInfoHash, expectedId,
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
        if (active.size() != actualSize || active.modified() != actualMtime) {
            // The visible file no longer matches the recorded active snapshot.
            verificationStorage.invalidateActive(database, scope, dayKey, active.hash());
        } else if (Objects.equals(active.hash(), expectedId)) {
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
        return buildEntry(descriptor, null);
    }

    public static Map<String, Object> buildEntry(Map<String, Object> descriptor, String resolvedId) {
        String scope = CatalogManifest.requireScope(descriptor);
        String period = (String) descriptor.get("period");
        String magnet = descriptor.get("magnet") instanceof String m && !m.isBlank() ? m : null;
        String sha256 = descriptor.get("sha256") instanceof String s && !s.isBlank()
                ? s.toLowerCase(Locale.ROOT)
                : null;
        if (magnet == null && sha256 == null) return null;
        String storageId = resolvedId != null && !resolvedId.isBlank()
                ? resolvedId
                : (magnet != null ? MagnetParser.parse(magnet).identity() : EntryContract.contentIdentity(sha256));
        boolean isBt = EntryContract.isBtInfoHash(storageId);
        var range = CatalogManifest.bounds(period);
        String start = range.start().toString();
        var row = new LinkedHashMap<String, Object>();
        row.put("scope", scope);
        row.put("period", period);
        row.put("period_kind", range.kind());
        row.put("trading_date", start);
        row.put("start_date", start);
        row.put("end_date", range.end().toString());
        row.put("file", "data/" + CatalogManifest.filePath(scope, period));
        row.put("magnet", magnet);
        row.put("info_hash", isBt ? storageId : null);
        if (!isBt) row.put("local_hash", storageId);
        row.put("size", descriptor.get("size_bytes"));
        row.put("sha256", magnet != null ? null : sha256);
        for (String field : List.of("rows", "symbols", "timezone", "source", "license", "synthetic", "published_at"))
            row.put(field, null);
        row.put("schema_version", 2);
        row.put("format_version", 2);
        row.put("version", 1);
        row.put("torrent_format", isBt ? "v1" : null);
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

    /**
     * Order verification from smallest/freshest to largest historical archives:
     * day packages (newest first) -> other packages -> month packages (newest first) -> year packages (newest first).
     */
    static int compareAdoptionOrder(String a, String b) {
        String pa = periodFromDescriptorPath(a);
        String pb = periodFromDescriptorPath(b);
        int ra = adoptionPriority(pa);
        int rb = adoptionPriority(pb);
        if (ra != rb) return Integer.compare(ra, rb);
        if (ra == 0 || ra == 2 || ra == 3) {
            int byPeriodDesc = pb.compareTo(pa);
            if (byPeriodDesc != 0) return byPeriodDesc;
        }
        return a.compareTo(b);
    }

    private static int adoptionPriority(String period) {
        return switch (periodGranularity(period)) {
            case "day" -> 0;
            case "month" -> 2;
            case "year" -> 3;
            default -> 1;
        };
    }

    public static String periodGranularity(String period) {
        if (period != null && period.length() == 8 && isAllDigits(period)) return "day";
        if (period != null && period.length() == 6 && isAllDigits(period)) return "month";
        if (period != null && period.length() == 4 && isAllDigits(period)) return "year";
        return "other";
    }

    private static boolean isAllDigits(String text) {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c < '0' || c > '9') return false;
        }
        return !text.isEmpty();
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
