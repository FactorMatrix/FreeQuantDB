package org.freequantdb.modules.storage.service;

import org.freequantdb.infrastructure.execution.ExecutionConfig;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.infrastructure.filesystem.FileOperations;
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
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * Unified local package discovery, single-pass cryptographic verification, data-side immutable
 * snapshot materialization, and SQLite {@code active} adoption independent of BitTorrent
 * downloading or seeding.
 *
 * <p>Both local mode and SSH data-local mode execute the exact same {@link #executeDataSideAdopt}
 * handler via {@link ExecutionRouter}; only execution location differs. SQLite writes stay
 * strictly on the main service and occur ONLY AFTER the verified immutable snapshot and optional
 * {@code .btmeta} have been atomically materialized on the data host.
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
    private final ExecutionRouter router;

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
            FileIntegrityValidator validator,
            ExecutionRouter router) {
        this.catalog = catalog;
        this.inventory = inventory;
        this.verificationStorage = verificationStorage;
        this.snapshots = snapshots;
        this.validator = validator;
        this.router = router;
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
        return adoptScopeRange(root, scope, firstDate, lastDate, null);
    }

    public BatchResult adoptScopeRange(
            Path root, String scope, String firstDate, String lastDate, ExecutionConfig exec) throws IOException {
        String validScope = CatalogManifest.validateScope(scope);
        Path realRoot = root.toRealPath();
        Path database = ensureDatabase(realRoot);
        Map<String, InventoryQueryStorage.ActiveRecord> activeByFile = inventory.activeByScope(database, validScope);
        var payload = new LinkedHashMap<String, Object>();
        payload.put("scope_filter", validScope);
        payload.put("exact_scope", true);
        if (firstDate != null && !firstDate.isBlank()) payload.put("first_date", firstDate);
        if (lastDate != null && !lastDate.isBlank()) payload.put("last_date", lastDate);
        payload.put("active_by_file", encodeActiveMap(activeByFile));
        return runAdoptBatch(realRoot, database, payload, null, exec, null, false);
    }

    /** Discover, verify, and adopt all local packages within a single canonical {@code scope}. */
    public BatchResult adoptScope(Path root, String scope) throws IOException {
        return adoptScopeRange(root, scope, null, null, null);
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
            Consumer<Progress> onProgress) throws IOException {
        return adoptAll(root, entryFilter, null, null, onProgress);
    }

    public BatchResult adoptAll(
            Path root,
            Predicate<Map<String, Object>> entryFilter,
            String scopeFilter,
            Set<String> granularities,
            Consumer<Progress> onProgress) throws IOException {
        return adoptAll(root, entryFilter, scopeFilter, granularities, null, onProgress);
    }

    public BatchResult adoptAll(
            Path root,
            Predicate<Map<String, Object>> entryFilter,
            String scopeFilter,
            Set<String> granularities,
            ExecutionConfig exec,
            Consumer<Progress> onProgress) throws IOException {
        List<String> filters = scopeFilter == null || scopeFilter.isBlank() ? List.of() : List.of(scopeFilter);
        return adoptScopes(root, entryFilter, filters, granularities, exec, onProgress);
    }

    public BatchResult adoptScopes(
            Path root,
            Predicate<Map<String, Object>> entryFilter,
            Collection<String> scopeFilters,
            Set<String> granularities,
            ExecutionConfig exec,
            Consumer<Progress> onProgress) throws IOException {
        Path realRoot = root.toRealPath();
        Path database = ensureDatabase(realRoot);
        var normalized = new java.util.LinkedHashSet<String>();
        if (scopeFilters != null) {
            for (String raw : scopeFilters) {
                if (raw == null) continue;
                String trimmed = raw.trim().replaceAll("^/+|/+$", "");
                if (!trimmed.isEmpty()) normalized.add(trimmed);
            }
        }
        Map<String, InventoryQueryStorage.ActiveRecord> activeByFile = inventory.activeAll(database);
        var payload = new LinkedHashMap<String, Object>();
        if (normalized.size() == 1) {
            payload.put("scope_filter", normalized.iterator().next());
        } else if (normalized.size() > 1) {
            payload.put("scope_filters", List.copyOf(normalized));
        }
        if (granularities != null && !granularities.isEmpty()) {
            payload.put("granularities", List.copyOf(granularities));
        }
        payload.put("active_by_file", encodeActiveMap(activeByFile));
        return runAdoptBatch(realRoot, database, payload, entryFilter, exec, onProgress, true);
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
        return adoptPackage(root, descriptorPath, null);
    }

    public PackageOutcome adoptPackage(Path root, String descriptorPath, ExecutionConfig exec) throws IOException {
        Path realRoot = root.toRealPath();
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
            PackageOutcome outcome = adoptSingleViaRouter(realRoot, descriptorPath, exec);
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

    @SuppressWarnings("unchecked")
    private PackageOutcome adoptSingleViaRouter(Path realRoot, String descriptorPath, ExecutionConfig exec)
            throws IOException {
        long startNanos = System.nanoTime();
        Path database = ensureDatabase(realRoot);
        String scope = safeScope(descriptorPath);
        Map<String, InventoryQueryStorage.ActiveRecord> activeByFile = scope.isEmpty()
                ? Map.of()
                : inventory.activeByScope(database, scope);
        var payload = new LinkedHashMap<String, Object>();
        payload.put("descriptors", List.of(descriptorPath));
        payload.put("active_by_file", encodeActiveMap(activeByFile));
        payload.put("return_outcomes", true);

        var committedOutcomes = new ArrayList<PackageOutcome>(1);
        Consumer<Map<String, Object>> consumer = frame -> {
            if ("item_done".equals(frame.get("event"))) {
                commitItemEvent(realRoot, database, frame, null, null, null);
            }
        };
        Map<String, Object> result = router.execute(
                exec,
                realRoot,
                "package.adopt_batch",
                payload,
                Duration.ofMinutes(30),
                consumer,
                this::executeDataSideAdopt);

        if (result.get("cached") instanceof Number c && c.longValue() > 0) {
            cacheHits.addAndGet(c.longValue());
        }
        if (result.get("outcomes") instanceof List<?> rawList && !rawList.isEmpty()
                && rawList.get(0) instanceof Map<?, ?> rawOutcome) {
            committedOutcomes.add(decodeOutcome((Map<String, Object>) rawOutcome));
        }
        if (!committedOutcomes.isEmpty()) return committedOutcomes.get(0);
        return new PackageOutcome(Status.SKIPPED, scope, descriptorPath, periodFromDescriptorPath(descriptorPath),
                null, null, "no_outcome", null, elapsedMs(startNanos));
    }

    @SuppressWarnings("unchecked")
    private BatchResult runAdoptBatch(
            Path realRoot,
            Path database,
            Map<String, Object> payload,
            Predicate<Map<String, Object>> entryFilter,
            ExecutionConfig exec,
            Consumer<Progress> onProgress,
            boolean publishActiveProgress) throws IOException {
        long startNanos = System.nanoTime();
        var adoptedCounter = new AtomicInteger();
        var invalidatedCounter = new AtomicInteger();
        var failures = new ArrayList<PackageOutcome>();
        final Object commitLock = new Object();

        if (publishActiveProgress) {
            Progress initial = new Progress("adopting", 0, 0, null, 0, 0);
            activeProgress = initial;
            if (onProgress != null) onProgress.accept(initial);
        }

        Consumer<Map<String, Object>> frameConsumer = frame -> {
            synchronized (commitLock) {
                if ("item_done".equals(frame.get("event"))) {
                    commitItemEvent(realRoot, database, frame, entryFilter, adoptedCounter, invalidatedCounter);
                    if ("INVALID".equals(frame.get("status"))) {
                        failures.add(decodeOutcome(frame));
                    }
                    return;
                }
                if (frame.containsKey("done") && frame.containsKey("total")) {
                    int done = ((Number) frame.get("done")).intValue();
                    int total = ((Number) frame.get("total")).intValue();
                    String current = frame.get("current") instanceof String s ? s
                            : (frame.get("detail") instanceof String d ? d : null);
                    int adoptedSoFar = frame.get("adopted") instanceof Number n
                            ? Math.max(adoptedCounter.get(), n.intValue()) : adoptedCounter.get();
                    int cachedSoFar = frame.get("cached") instanceof Number n ? n.intValue() : 0;
                    Progress step = new Progress("adopting", done, total, current, adoptedSoFar, cachedSoFar);
                    if (publishActiveProgress) activeProgress = step;
                    if (onProgress != null) onProgress.accept(step);
                }
            }
        };

        try {
            // Note: When an in-JVM Predicate entryFilter is supplied (legacy seeding call), pass it locally
            // or filter on commit in SSH mode (item_done).
            Map<String, Object> remoteOrLocal = router.execute(
                    exec,
                    realRoot,
                    "package.adopt_batch",
                    payload,
                    Duration.ofMinutes(60),
                    frameConsumer,
                    (r, p, conc, cb) -> executeDataSideAdopt(r, p, conc, cb, entryFilter));

            int cached = remoteOrLocal.get("cached") instanceof Number n ? n.intValue() : 0;
            int missing = remoteOrLocal.get("missing") instanceof Number n ? n.intValue() : 0;
            int skipped = remoteOrLocal.get("skipped") instanceof Number n ? n.intValue() : 0;
            if (cached > 0) cacheHits.addAndGet(cached);

            // Safety fallback if any failure wasn't streamed (e.g. direct tests).
            if (failures.isEmpty() && remoteOrLocal.get("failures") instanceof List<?> rawFails) {
                for (Object item : rawFails) {
                    if (item instanceof Map<?, ?> m) {
                        failures.add(decodeOutcome((Map<String, Object>) m));
                    }
                }
            }
            return new BatchResult(
                    adoptedCounter.get(),
                    cached,
                    missing,
                    skipped,
                    invalidatedCounter.get(),
                    List.copyOf(failures),
                    elapsedMs(startNanos));
        } finally {
            if (publishActiveProgress) activeProgress = null;
        }
    }

    @SuppressWarnings("unchecked")
    private void commitItemEvent(
            Path realRoot,
            Path database,
            Map<String, Object> frame,
            Predicate<Map<String, Object>> entryFilter,
            AtomicInteger adoptedCounter,
            AtomicInteger invalidatedCounter) {
        String status = Objects.toString(frame.get("status"), "");
        String scope = Objects.toString(frame.get("scope"), "");
        String dayKey = Objects.toString(frame.get("day_key"), "");
        if ("ADOPTED".equals(status)) {
            Map<String, Object> descriptor = frame.get("descriptor") instanceof Map<?, ?> m
                    ? (Map<String, Object>) m : null;
            String expectedId = frame.get("local_hash") instanceof String s ? s : null;
            if (descriptor == null || expectedId == null) return;
            Map<String, Object> entry = buildEntry(descriptor, expectedId);
            if (entry == null) return;
            if (entryFilter != null && !entryFilter.test(entry)) return;

            long size = frame.get("size") instanceof Number n ? n.longValue() : -1L;
            long mtimeNs = frame.get("mtime_ns") instanceof Number n ? n.longValue() : 0L;
            String verificationMethod = frame.get("verification_method") instanceof String s ? s : "full";
            String verifiedSha256 = frame.get("sha256") instanceof String s ? s : null;
            String supersededHash = frame.get("superseded_hash") instanceof String s ? s : null;

            try {
                if (supersededHash != null && !supersededHash.isBlank() && !supersededHash.equals(expectedId)
                        && !scope.isBlank() && !dayKey.isBlank()) {
                    verificationStorage.invalidateActive(database, scope, dayKey, supersededHash);
                }
                snapshots.commitDataSideAdopted(realRoot, entry, size, mtimeNs, verificationMethod, verifiedSha256);
                if (adoptedCounter != null) adoptedCounter.incrementAndGet();
            } catch (IOException error) {
                throw new UncheckedIOException("Failed to commit adopted package in SQLite: " + error.getMessage(), error);
            }
        } else if (Boolean.TRUE.equals(frame.get("invalidate_active"))) {
            String activeHash = frame.get("active_hash") instanceof String s ? s : null;
            if (activeHash != null && !activeHash.isBlank() && !scope.isBlank() && !dayKey.isBlank()) {
                if (verificationStorage.invalidateActive(database, scope, dayKey, activeHash)
                        && invalidatedCounter != null) {
                    invalidatedCounter.incrementAndGet();
                }
            }
        }
    }

    /**
     * Unified data-side batch adoption handler invoked verbatim in BOTH local mode (via
     * {@link ExecutionRouter}) and remote SSH mode (via {@code DataLocalWorker}).
     *
     * <p>Performs all catalog discovery, file stat/cache checks, bounded-parallel single-pass
     * SHA-256 + BitTorrent v1 verification, and atomic {@code .state/history/<id>/<file>} +
     * {@code .btmeta} materialization strictly on the data host. Never touches SQLite.
     */
    public Map<String, Object> executeDataSideAdopt(
            Path realRoot,
            Map<String, Object> payload,
            int ioConcurrency,
            Consumer<Map<String, Object>> onProgress) throws IOException {
        return executeDataSideAdopt(realRoot, payload, ioConcurrency, onProgress, null);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> executeDataSideAdopt(
            Path realRoot,
            Map<String, Object> payload,
            int ioConcurrency,
            Consumer<Map<String, Object>> onProgress,
            Predicate<Map<String, Object>> entryFilter) throws IOException {
        long startNanos = System.nanoTime();
        String scopeFilter = payload.get("scope_filter") instanceof String s ? s.trim().replaceAll("^/+|/+$", "") : "";
        List<String> scopeFilters = new ArrayList<>();
        if (payload.get("scope_filters") instanceof Collection<?> rawScopes) {
            for (Object item : rawScopes) {
                if (item instanceof String s) {
                    String trimmed = s.trim().replaceAll("^/+|/+$", "");
                    if (!trimmed.isEmpty()) scopeFilters.add(trimmed);
                }
            }
        }
        if (!scopeFilter.isEmpty() && scopeFilters.isEmpty()) scopeFilters.add(scopeFilter);
        boolean exactScope = Boolean.TRUE.equals(payload.get("exact_scope"));
        String firstDate = payload.get("first_date") instanceof String s && !s.isBlank() ? s : null;
        String lastDate = payload.get("last_date") instanceof String s && !s.isBlank() ? s : null;
        Set<String> allowedGranularities = null;
        if (payload.get("granularities") instanceof Collection<?> rawGran && !rawGran.isEmpty()) {
            var set = new java.util.LinkedHashSet<String>();
            for (Object item : rawGran) if (item instanceof String s && !s.isBlank()) set.add(s.trim());
            if (!set.isEmpty()) allowedGranularities = set;
        }
        Map<String, Map<String, Object>> activeByFile = payload.get("active_by_file") instanceof Map<?, ?> m
                ? (Map<String, Map<String, Object>>) m : Map.of();
        boolean returnOutcomes = Boolean.TRUE.equals(payload.get("return_outcomes"));

        List<String> descriptors;
        if (payload.get("descriptors") instanceof List<?> explicit && !explicit.isEmpty()) {
            descriptors = new ArrayList<>(explicit.size());
            for (Object item : explicit) {
                if (item instanceof String s && !s.isBlank()) descriptors.add(s);
            }
        } else {
            String walkScope = exactScope && scopeFilters.size() == 1 ? scopeFilters.get(0) : null;
            descriptors = new ArrayList<>();
            for (String path : LocalCatalogFiles.paths(realRoot, walkScope, ".parquet.json")) {
                if (!scopeFilters.isEmpty() && !(exactScope && scopeFilters.size() == 1)) {
                    String pkgScope = safeScope(path);
                    boolean matched = false;
                    for (String filter : scopeFilters) {
                        if (pkgScope.equals(filter) || pkgScope.startsWith(filter + "/")) {
                            matched = true;
                            break;
                        }
                    }
                    if (!matched) continue;
                }
                String period = periodFromDescriptorPath(path);
                if (allowedGranularities != null && !allowedGranularities.contains(periodGranularity(period))) continue;
                if ((firstDate != null || lastDate != null) && !periodOverlaps(period, firstDate, lastDate)) continue;
                descriptors.add(path);
            }
            descriptors.sort(LocalPackageAdoption::compareAdoptionOrder);
        }

        int total = descriptors.size();
        var doneCount = new AtomicInteger();
        var adoptedCount = new AtomicInteger();
        var cachedCount = new AtomicInteger();
        var missingCount = new AtomicInteger();
        var skippedCount = new AtomicInteger();
        var invalidatedCount = new AtomicInteger();
        var bytesReadTotal = new AtomicLong();

        emitProgressFrame(onProgress, 0, total, null, 0, 0, 0L);

        List<Map<String, Object>> itemResults = FileIntegrityValidator.runBounded(descriptors, ioConcurrency, descriptorPath -> {
            Map<String, Object> item = adoptSingleDataSide(realRoot, descriptorPath, activeByFile, entryFilter);
            String status = String.valueOf(item.get("status"));
            long readBytes = item.get("bytes_read") instanceof Number n ? n.longValue() : 0L;
            long totalRead = readBytes > 0 ? bytesReadTotal.addAndGet(readBytes) : bytesReadTotal.get();
            switch (status) {
                case "ADOPTED" -> adoptedCount.incrementAndGet();
                case "CACHED" -> cachedCount.incrementAndGet();
                case "MISSING" -> {
                    missingCount.incrementAndGet();
                    if (Boolean.TRUE.equals(item.get("invalidate_active"))) invalidatedCount.incrementAndGet();
                }
                case "SKIPPED" -> skippedCount.incrementAndGet();
                case "INVALID" -> {
                    if (Boolean.TRUE.equals(item.get("invalidate_active"))) invalidatedCount.incrementAndGet();
                }
            }
            if ("ADOPTED".equals(status) || "INVALID".equals(status) || Boolean.TRUE.equals(item.get("invalidate_active"))) {
                if (onProgress != null) {
                    var event = new LinkedHashMap<>(item);
                    event.put("event", "item_done");
                    onProgress.accept(event);
                }
            }
            int done = doneCount.incrementAndGet();
            emitProgressFrame(onProgress, done, total, descriptorPath, adoptedCount.get(), cachedCount.get(), totalRead);
            return item;
        });

        var failures = new ArrayList<Map<String, Object>>();
        for (var item : itemResults) {
            if ("INVALID".equals(item.get("status"))) failures.add(item);
        }
        long elapsedMs = Math.max(1L, elapsedMs(startNanos));
        var summary = new LinkedHashMap<String, Object>();
        summary.put("adopted", adoptedCount.get());
        summary.put("cached", cachedCount.get());
        summary.put("missing", missingCount.get());
        summary.put("skipped", skippedCount.get());
        summary.put("invalidated", invalidatedCount.get());
        summary.put("failures", failures);
        summary.put("bytes_read", bytesReadTotal.get());
        summary.put("elapsed_ms", elapsedMs);
        summary.put("throughput_bps", (bytesReadTotal.get() * 1000L) / elapsedMs);
        if (returnOutcomes) {
            summary.put("outcomes", itemResults);
        }
        return summary;
    }

    private Map<String, Object> adoptSingleDataSide(
            Path realRoot,
            String descriptorPath,
            Map<String, Map<String, Object>> activeByFile,
            Predicate<Map<String, Object>> entryFilter) {
        long startNanos = System.nanoTime();
        String fallbackScope = safeScope(descriptorPath);
        String fallbackPeriod = periodFromDescriptorPath(descriptorPath);
        String guessedDataRel = "data/" + descriptorPath.substring(0, descriptorPath.length() - 5);
        Map<String, Object> preActive = activeByFile.get(guessedDataRel);

        try {
            // Fast existence check before parsing catalog JSON when file is absent on disk.
            Path guessedData = LocalFileEvidence.checked(realRoot, guessedDataRel);
            if (!Files.isRegularFile(guessedData, LinkOption.NOFOLLOW_LINKS)) {
                var out = outcomeMap(Status.MISSING, fallbackScope, descriptorPath, fallbackPeriod,
                        null, null, "local_missing", null, elapsedMs(startNanos), 0L);
                if (preActive != null) {
                    out.put("invalidate_active", true);
                    out.put("active_hash", preActive.get("hash"));
                    out.put("day_key", preActive.get("day"));
                }
                return out;
            }

            Map<String, Object> descriptor;
            try {
                descriptor = catalog.visiblePackage(realRoot, descriptorPath);
            } catch (IOException | IllegalArgumentException e) {
                return outcomeMap(Status.INVALID, fallbackScope, descriptorPath, fallbackPeriod,
                        null, null, "descriptor_invalid", e.getMessage(), elapsedMs(startNanos), 0L);
            }
            if (descriptor == null) {
                return outcomeMap(Status.SKIPPED, fallbackScope, descriptorPath, fallbackPeriod,
                        null, null, "descriptor_missing", null, elapsedMs(startNanos), 0L);
            }

            String scope = CatalogManifest.requireScope(descriptor);
            String period = (String) descriptor.get("period");
            var bounds = CatalogManifest.bounds(period);
            String dayKey = "day".equals(bounds.kind())
                    ? bounds.start().toString()
                    : bounds.kind() + ":" + period;
            String dataRel = (String) descriptor.get("file");
            Path data = LocalFileEvidence.checked(realRoot, dataRel);
            Map<String, Object> activeRecord = activeByFile.get(dataRel);

            var before = LocalFileEvidence.stamp(data);
            if (before == null) {
                var out = outcomeMap(Status.MISSING, scope, descriptorPath, period,
                        null, null, "local_missing", null, elapsedMs(startNanos), 0L);
                if (activeRecord != null) {
                    out.put("invalidate_active", true);
                    out.put("active_hash", activeRecord.get("hash"));
                    out.put("day_key", dayKey);
                }
                return out;
            }
            long actualSize = before.get(2).longValue();
            long actualMtime = before.get(3).longValue();

            if (entryFilter != null) {
                var candidate = buildEntry(descriptor);
                if (candidate == null || !entryFilter.test(candidate)) {
                    return outcomeMap(Status.SKIPPED, scope, descriptorPath, period,
                            null, null, "filtered", null, elapsedMs(startNanos), 0L);
                }
            }

            long expectedSize = descriptor.get("size_bytes") instanceof Number n ? n.longValue() : -1L;
            String magnet = descriptor.get("magnet") instanceof String m && !m.isBlank() ? m : null;
            String expectedSha256 = descriptor.get("sha256") instanceof String s && !s.isBlank()
                    ? s.toLowerCase(Locale.ROOT)
                    : null;
            boolean hasMagnet = magnet != null;
            if (!hasMagnet && expectedSha256 == null) {
                return outcomeMap(Status.SKIPPED, scope, descriptorPath, period,
                        null, null, "no_verification_digest", "Descriptor provides neither magnet nor sha256",
                        elapsedMs(startNanos), 0L);
            }

            String activeHash = activeRecord != null && activeRecord.get("hash") instanceof String s ? s : null;
            String activeSha = activeRecord != null && activeRecord.get("sha256") instanceof String s ? s : null;
            String expectedId;
            try {
                if (hasMagnet) {
                    expectedId = MagnetParser.parse(magnet).identity();
                } else if (activeHash != null && expectedSha256 != null && expectedSha256.equalsIgnoreCase(activeSha)) {
                    expectedId = activeHash;
                } else {
                    expectedId = EntryContract.contentIdentity(expectedSha256);
                }
            } catch (IllegalArgumentException badMagnet) {
                return outcomeMap(Status.INVALID, scope, descriptorPath, period,
                        null, null, "invalid_magnet", badMagnet.getMessage(), elapsedMs(startNanos), 0L);
            }
            String btInfoHash = EntryContract.isBtInfoHash(expectedId) ? expectedId : null;

            // Fast-path cache check: 0 payload bytes read when active record + immutable snapshot + btmeta match.
            if (isCacheValid(realRoot, data, activeRecord, expectedId, expectedSha256, expectedSize,
                    actualSize, actualMtime, hasMagnet)) {
                return outcomeMap(Status.CACHED, scope, descriptorPath, period,
                        btInfoHash, expectedId, null, null, elapsedMs(startNanos), 0L);
            }

            // Single-pass SHA-256 + BT v1 verification + atomic .btmeta materialization on data host.
            FileVerificationResult verified = validator.verify(FileVerificationRequest.full(
                    realRoot, data, btInfoHash, expectedSha256, expectedSize > 0 ? expectedSize : null, hasMagnet));
            if (!verified.valid()) {
                String reason = "bt_identity_mismatch".equals(verified.reason()) && expectedSha256 == null
                        ? "missing_torrent_metadata"
                        : verified.reason();
                var out = outcomeMap(Status.INVALID, scope, descriptorPath, period,
                        btInfoHash, expectedId, reason, verified.detail(), elapsedMs(startNanos), actualSize);
                if (!"file_changed_during_check".equals(verified.reason())
                        && shouldInvalidateActive(activeRecord, actualSize, actualMtime, expectedId)) {
                    out.put("invalidate_active", true);
                    out.put("active_hash", activeHash);
                    out.put("day_key", dayKey);
                }
                return out;
            }

            // Atomically materialize immutable snapshot (.state/history/<expectedId>/<filename>) on data host
            // BEFORE notifying main service to commit SQLite active.
            Path immutable = LocalFileEvidence.checked(
                    realRoot, ".state/history/" + expectedId + "/" + data.getFileName());
            if (!Files.isRegularFile(immutable, LinkOption.NOFOLLOW_LINKS) || !Files.isSameFile(data, immutable)) {
                FileOperations.atomicLink(data, immutable, false);
            }
            var after = LocalFileEvidence.stamp(data);
            if (after == null || !before.subList(0, 4).equals(after.subList(0, 4))
                    || Files.size(immutable) != actualSize) {
                return outcomeMap(Status.INVALID, scope, descriptorPath, period,
                        btInfoHash, expectedId, "file_changed_during_check",
                        "Local package payload changed while installing immutable snapshot",
                        elapsedMs(startNanos), actualSize);
            }

            var out = outcomeMap(Status.ADOPTED, scope, descriptorPath, period,
                    btInfoHash, expectedId, null, null, elapsedMs(startNanos), actualSize);
            out.put("day_key", dayKey);
            out.put("descriptor", descriptor);
            out.put("size", actualSize);
            out.put("mtime_ns", actualMtime);
            out.put("has_magnet", hasMagnet);
            out.put("verification_method", expectedSha256 != null ? "full" : "bt");
            if (expectedSha256 != null) out.put("sha256", expectedSha256);
            else if (verified.actualSha256() != null) out.put("sha256", verified.actualSha256());
            if (activeHash != null && !expectedId.equals(activeHash)) {
                out.put("superseded_hash", activeHash);
            }
            return out;
        } catch (IOException | RuntimeException error) {
            return outcomeMap(Status.INVALID, fallbackScope, descriptorPath, fallbackPeriod,
                    null, null, "adoption_error", Objects.toString(error.getMessage(), error.getClass().getSimpleName()),
                    elapsedMs(startNanos), 0L);
        }
    }

    private static boolean isCacheValid(
            Path realRoot,
            Path data,
            Map<String, Object> active,
            String expectedId,
            String expectedSha256,
            long expectedSize,
            long actualSize,
            long actualMtime,
            boolean hasMagnet) throws IOException {
        if (active == null) return false;
        if (!expectedId.equals(active.get("hash"))) return false;
        String activeSha = active.get("sha256") instanceof String s ? s : null;
        if (expectedSha256 != null && !expectedSha256.equalsIgnoreCase(activeSha)) return false;
        if (expectedSize > 0 && expectedSize != actualSize) return false;
        long activeSize = active.get("size") instanceof Number n ? n.longValue() : -1L;
        long activeMtime = active.get("mtime_ns") instanceof Number n ? n.longValue() : Long.MIN_VALUE;
        if (activeSize != actualSize || !LocalFileEvidence.sameMtime(activeMtime, actualMtime)) return false;
        Path immutable = LocalFileEvidence.checked(
                realRoot, ".state/history/" + expectedId + "/" + data.getFileName());
        var immutableStamp = LocalFileEvidence.stamp(immutable);
        if (immutableStamp == null
                || immutableStamp.get(2).longValue() != actualSize
                || !LocalFileEvidence.sameMtime(immutableStamp.get(3).longValue(), actualMtime)) {
            return false;
        }
        if (hasMagnet) {
            Path meta = LocalFileEvidence.checked(
                    realRoot, ".state/history/" + expectedId + "/" + data.getFileName() + ".btmeta");
            if (!Files.isRegularFile(meta, LinkOption.NOFOLLOW_LINKS)) return false;
        }
        return true;
    }

    private static boolean shouldInvalidateActive(
            Map<String, Object> active, long actualSize, long actualMtime, String expectedId) {
        if (active == null) return false;
        long activeSize = active.get("size") instanceof Number n ? n.longValue() : -1L;
        long activeMtime = active.get("mtime_ns") instanceof Number n ? n.longValue() : Long.MIN_VALUE;
        return activeSize != actualSize
                || !LocalFileEvidence.sameMtime(activeMtime, actualMtime)
                || Objects.equals(active.get("hash"), expectedId);
    }

    private static Map<String, Map<String, Object>> encodeActiveMap(
            Map<String, InventoryQueryStorage.ActiveRecord> activeByFile) {
        var encoded = new LinkedHashMap<String, Map<String, Object>>(activeByFile.size());
        for (var entry : activeByFile.entrySet()) {
            var rec = entry.getValue();
            var m = new LinkedHashMap<String, Object>();
            m.put("hash", rec.hash());
            m.put("day", rec.day());
            m.put("size", rec.size());
            m.put("mtime_ns", rec.modified());
            if (rec.sha256() != null) m.put("sha256", rec.sha256());
            encoded.put(entry.getKey(), m);
        }
        return encoded;
    }

    private static Map<String, Object> outcomeMap(
            Status status,
            String scope,
            String descriptorPath,
            String period,
            String infoHash,
            String localHash,
            String reason,
            String detail,
            long durationMs,
            long bytesRead) {
        var map = new LinkedHashMap<String, Object>();
        map.put("status", status.name());
        map.put("scope", scope);
        map.put("descriptor_path", descriptorPath);
        map.put("period", period);
        if (infoHash != null) map.put("info_hash", infoHash);
        if (localHash != null) map.put("local_hash", localHash);
        if (reason != null) map.put("reason", reason);
        if (detail != null) map.put("detail", detail);
        map.put("duration_ms", durationMs);
        map.put("bytes_read", bytesRead);
        return map;
    }

    private static PackageOutcome decodeOutcome(Map<String, Object> raw) {
        Status status = Status.valueOf(String.valueOf(raw.getOrDefault("status", "SKIPPED")));
        return new PackageOutcome(
                status,
                Objects.toString(raw.get("scope"), ""),
                Objects.toString(raw.get("descriptor_path"), ""),
                Objects.toString(raw.get("period"), ""),
                raw.get("info_hash") instanceof String s ? s : null,
                raw.get("local_hash") instanceof String s ? s : null,
                raw.get("reason") instanceof String s ? s : null,
                raw.get("detail") instanceof String s ? s : null,
                raw.get("duration_ms") instanceof Number n ? n.longValue() : 0L);
    }

    private static void emitProgressFrame(
            Consumer<Map<String, Object>> onProgress,
            int done,
            int total,
            String current,
            int adopted,
            int cached,
            long bytesRead) {
        if (onProgress == null) return;
        var frame = new LinkedHashMap<String, Object>();
        frame.put("phase", "adopting");
        frame.put("done", done);
        frame.put("total", total);
        frame.put("adopted", adopted);
        frame.put("cached", cached);
        frame.put("bytes_read", bytesRead);
        if (current != null && !current.isBlank()) frame.put("current", current);
        onProgress.accept(frame);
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
