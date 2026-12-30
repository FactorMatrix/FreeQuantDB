package org.freequantdb.modules.storage.service;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.execution.ExecutionConfig;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.infrastructure.metainfo.MagnetParser;
import org.freequantdb.infrastructure.metainfo.SinglePassTorrentHash;
import org.freequantdb.infrastructure.parquet.ParquetAccess;
import org.freequantdb.infrastructure.parquet.ParquetConcatenator;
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

/**
 * Generic, schema-agnostic local archive aggregator powered by lossless Java RowGroup
 * concatenation ({@link ParquetConcatenator}).
 *
 * <p>Both local mode and SSH data-local mode execute the exact same {@link #executeDataSideAggregate}
 * handler via {@link ExecutionRouter}: child discovery, Parquet footer verification, single-pass
 * concatenation + SHA-256 + BT v1 hashing, and atomic immutable/visible installation all run on
 * the data host with zero SMB reads. SQLite registration runs strictly on the main service AFTER
 * verified on-disk materialization.
 */
@Service
public class LocalArchiveAggregator {
    public enum Status {
        AGGREGATED,
        ALREADY_READY,
        FALLBACK_DOWNLOAD,
        SKIPPED_INCOMPLETE,
        SKIPPED_NO_ARCHIVE,
        ERROR
    }

    public record PackageResult(
            Status status,
            String scope,
            String period,
            String descriptorPath,
            Map<String, Object> descriptor,
            Map<String, Object> entry,
            List<String> usedChildren,
            String reason,
            long durationMs) {}

    public record BatchResult(
            List<PackageResult> aggregated,
            List<PackageResult> alreadyReady,
            List<PackageResult> fallbackDownloads,
            int skippedIncomplete,
            int skippedNoArchive,
            List<PackageResult> errors,
            long durationMs) {
        public boolean changed() {
            return !aggregated.isEmpty();
        }

        public List<Map<String, Object>> fallbackDescriptors() {
            var list = new ArrayList<Map<String, Object>>(fallbackDownloads.size());
            for (var item : fallbackDownloads) {
                if (item.descriptor() != null && "available".equals(item.descriptor().get("magnet_status"))) {
                    list.add(item.descriptor());
                }
            }
            return list;
        }

        public List<Map<String, Object>> activeParentEntries() {
            var list = new ArrayList<Map<String, Object>>(aggregated.size() + alreadyReady.size());
            for (var item : aggregated) {
                if (item.entry() != null) list.add(item.entry());
            }
            for (var item : alreadyReady) {
                if (item.entry() != null) list.add(item.entry());
            }
            return list;
        }

        public Map<String, Object> toSummaryMap() {
            var out = new LinkedHashMap<String, Object>();
            out.put("aggregated", aggregated.stream().map(PackageResult::descriptorPath).toList());
            out.put("already_ready", alreadyReady.stream().map(PackageResult::descriptorPath).toList());
            out.put("fallback_downloads", fallbackDownloads.stream().map(PackageResult::descriptorPath).toList());
            out.put("skipped_incomplete", skippedIncomplete);
            out.put("skipped_no_archive", skippedNoArchive);
            out.put("errors", errors.stream()
                    .map(e -> Map.of("path", e.descriptorPath(), "reason", Objects.toString(e.reason(), "")))
                    .toList());
            out.put("duration_ms", durationMs);
            return out;
        }
    }

    private final LocalCatalogFiles catalog;
    private final InventoryQueryStorage inventory;
    private final InventoryVerificationStorage verificationStorage;
    private final SnapshotFiles snapshots;
    private final LocalPackageAdoption adoption;
    private final FileIntegrityValidator validator;
    private final ExecutionRouter router;
    private final AsyncOperations jobs;

    private final ConcurrentHashMap<String, CompletableFuture<PackageResult>> inFlight = new ConcurrentHashMap<>();

    public LocalArchiveAggregator(
            LocalCatalogFiles catalog,
            InventoryQueryStorage inventory,
            InventoryVerificationStorage verificationStorage,
            SnapshotFiles snapshots,
            LocalPackageAdoption adoption,
            FileIntegrityValidator validator,
            ExecutionRouter router,
            AsyncOperations jobs) {
        this.catalog = catalog;
        this.inventory = inventory;
        this.verificationStorage = verificationStorage;
        this.snapshots = snapshots;
        this.adoption = adoption;
        this.validator = validator;
        this.router = router;
        this.jobs = jobs;
    }

    /** Shared SDK/CLI/Publisher operation exposing the exact lossless RowGroup concatenator. */
    @SdkOperation("storage.concatenate")
    public CompletableFuture<Map<String, Object>> storageConcatenate(Map<String, Object> args) {
        return jobs.io(() -> {
            if (!(args.get("inputs") instanceof List<?> rawInputs) || rawInputs.isEmpty()
                    || !(args.get("output") instanceof String rawOutput) || rawOutput.isBlank()) {
                throw new IllegalArgumentException("storage.concatenate requires non-empty inputs and output path");
            }
            List<Path> inputs = new ArrayList<>(rawInputs.size());
            for (Object item : rawInputs) {
                if (!(item instanceof String s) || s.isBlank()) {
                    throw new IllegalArgumentException("Invalid input Parquet path in storage.concatenate");
                }
                inputs.add(Path.of(s).toAbsolutePath().normalize());
            }
            Path output = Path.of(rawOutput).toAbsolutePath().normalize();
            var result = ParquetConcatenator.concatenate(inputs, output);
            var out = new LinkedHashMap<String, Object>();
            out.put("output", output.toString());
            out.put("rows", result.rows());
            out.put("row_groups", result.rowGroups());
            out.put("size_bytes", result.sizeBytes());
            out.put("sha256", result.sha256());
            return Map.of("value", out);
        });
    }

    /** Unified data-side handler for {@code storage.concatenate}. */
    @SuppressWarnings("unchecked")
    public Map<String, Object> executeDataSideConcatenate(
            Path root, Map<String, Object> payload, int ioConcurrency, Consumer<Map<String, Object>> onProgress)
            throws IOException {
        if (!(payload.get("inputs") instanceof List<?> rawInputs) || rawInputs.isEmpty()
                || !(payload.get("output") instanceof String relOutput) || relOutput.isBlank()) {
            throw new IllegalArgumentException("storage.concatenate requires relative inputs and output");
        }
        List<Path> inputs = new ArrayList<>(rawInputs.size());
        for (Object item : rawInputs) {
            if (!(item instanceof String rel) || rel.isBlank()) {
                throw new IllegalArgumentException("Invalid relative input path");
            }
            inputs.add(LocalFileEvidence.readable(root, rel));
        }
        Path target = LocalFileEvidence.checked(root, relOutput);
        if (!target.startsWith(LocalFileEvidence.checked(root, ".state/staging"))) {
            throw new IllegalArgumentException("Remote concatenation output must stay under .state/staging");
        }
        long startNanos = System.nanoTime();
        if (onProgress != null) {
            onProgress.accept(Map.of(
                    "operation", "storage.concatenate", "done", 0, "total", inputs.size(),
                    "bytes_read", 0L, "detail", relOutput));
        }
        var result = ParquetConcatenator.concatenate(inputs, target);
        long elapsedMs = Math.max(1L, elapsedMs(startNanos));
        if (onProgress != null) {
            onProgress.accept(Map.of(
                    "operation", "storage.concatenate", "done", inputs.size(), "total", inputs.size(),
                    "bytes_read", result.sizeBytes(), "detail", relOutput));
        }
        return Map.of(
                "rows", result.rows(),
                "row_groups", result.rowGroups(),
                "size_bytes", result.sizeBytes(),
                "sha256", result.sha256(),
                "elapsed_ms", elapsedMs);
    }

    /** Shared SDK/CLI operation to run local archive aggregation for one package, scope, or full root. */
    @SdkOperation("storage.aggregate")
    public CompletableFuture<Map<String, Object>> storageAggregate(Map<String, Object> args) {
        return jobs.io(() -> {
            if (!(args.get("root") instanceof String rawRoot) || rawRoot.isBlank()) {
                throw new IllegalArgumentException("storage.aggregate requires root");
            }
            Path root = Path.of(rawRoot).toRealPath();
            ExecutionConfig exec = args.get("execution_config") instanceof ExecutionConfig cfg ? cfg : null;
            if (args.get("path") instanceof String path && !path.isBlank()) {
                var single = tryAggregatePackage(root, path, exec);
                var out = new LinkedHashMap<String, Object>();
                out.put("status", single.status().name().toLowerCase(Locale.ROOT));
                out.put("scope", single.scope());
                out.put("period", single.period());
                out.put("path", single.descriptorPath());
                out.put("used_children", single.usedChildren());
                out.put("reason", single.reason());
                out.put("duration_ms", single.durationMs());
                return Map.of("value", out);
            }
            BatchResult batch = args.get("scope") instanceof String scope && !scope.isBlank()
                    ? aggregateScope(root, scope, exec)
                    : aggregateAll(root, exec);
            return Map.of("value", batch.toSummaryMap());
        });
    }

    /** Scan every scope in the catalog (including 0%-coverage scopes) and aggregate eligible archives. */
    public BatchResult aggregateAll(Path root, ExecutionConfig exec) throws IOException {
        return aggregateAll(root, exec, null);
    }

    public BatchResult aggregateAll(Path root, ExecutionConfig exec, Consumer<Map<String, Object>> onProgress)
            throws IOException {
        return runAggregateBatch(root, null, null, exec, onProgress);
    }

    /** Scan one scope in the catalog and aggregate eligible year/month archives (year before month). */
    public BatchResult aggregateScope(Path root, String scope, ExecutionConfig exec) throws IOException {
        return aggregateScope(root, scope, exec, null);
    }

    public BatchResult aggregateScope(
            Path root, String scope, ExecutionConfig exec, Consumer<Map<String, Object>> onProgress)
            throws IOException {
        return runAggregateBatch(root, CatalogManifest.validateScope(scope), null, exec, onProgress);
    }

    /**
     * Try to assemble one official year/month archive from verified local child packages.
     * Concurrent requests for the same {@code (root, descriptorPath)} coalesce into one run.
     */
    public PackageResult tryAggregatePackage(Path root, String descriptorPath, ExecutionConfig exec)
            throws IOException {
        Path realRoot = root.toRealPath();
        String key = realRoot + "|" + descriptorPath;
        var mine = new CompletableFuture<PackageResult>();
        var existing = inFlight.putIfAbsent(key, mine);
        if (existing != null) {
            try {
                return existing.join();
            } catch (CompletionException error) {
                if (error.getCause() instanceof IOException io) throw io;
                if (error.getCause() instanceof RuntimeException rt) throw rt;
                throw new IOException("Concurrent local archive aggregation failed", error.getCause());
            }
        }
        try {
            String scope = safeScope(descriptorPath);
            BatchResult batch = runAggregateBatch(
                    realRoot, scope.isEmpty() ? null : scope, descriptorPath, exec, null);
            PackageResult result;
            if (!batch.aggregated().isEmpty()) result = batch.aggregated().get(0);
            else if (!batch.alreadyReady().isEmpty()) result = batch.alreadyReady().get(0);
            else if (!batch.fallbackDownloads().isEmpty()) result = batch.fallbackDownloads().get(0);
            else if (!batch.errors().isEmpty()) result = batch.errors().get(0);
            else if (batch.skippedIncomplete() > 0) {
                result = new PackageResult(Status.SKIPPED_INCOMPLETE, scope, periodFromDescriptorPath(descriptorPath),
                        descriptorPath, null, null, List.of(), "incomplete", batch.durationMs());
            } else {
                result = new PackageResult(Status.SKIPPED_NO_ARCHIVE, scope, periodFromDescriptorPath(descriptorPath),
                        descriptorPath, null, null, List.of(), "skipped", batch.durationMs());
            }
            mine.complete(result);
            return result;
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
    private BatchResult runAggregateBatch(
            Path root,
            String scopeFilter,
            String singleDescriptorPath,
            ExecutionConfig exec,
            Consumer<Map<String, Object>> onProgress) throws IOException {
        long startNanos = System.nanoTime();
        Path realRoot = root.toRealPath();
        Path database = ensureDatabase(realRoot);

        Map<String, List<InventoryQueryStorage.ActiveRecord>> grouped =
                inventory.activeGroupedByScope(database, scopeFilter);
        var activeByScope = new LinkedHashMap<String, List<Map<String, Object>>>(grouped.size());
        for (var entry : grouped.entrySet()) {
            var list = new ArrayList<Map<String, Object>>(entry.getValue().size());
            for (var rec : entry.getValue()) {
                var item = new LinkedHashMap<String, Object>();
                item.put("file", rec.file());
                item.put("hash", rec.hash());
                item.put("day", rec.day());
                item.put("size", rec.size());
                item.put("mtime_ns", rec.modified());
                if (rec.sha256() != null) item.put("sha256", rec.sha256());
                list.add(item);
            }
            activeByScope.put(entry.getKey(), list);
        }

        var payload = new LinkedHashMap<String, Object>();
        if (scopeFilter != null && !scopeFilter.isBlank()) payload.put("scope_filter", scopeFilter);
        if (singleDescriptorPath != null && !singleDescriptorPath.isBlank()) {
            payload.put("descriptor_path", singleDescriptorPath);
        }
        payload.put("active_by_scope", activeByScope);

        final Object commitLock = new Object();
        var aggregated = new ArrayList<PackageResult>();
        var alreadyReady = new ArrayList<PackageResult>();
        var fallbackDownloads = new ArrayList<PackageResult>();
        var errors = new ArrayList<PackageResult>();

        Consumer<Map<String, Object>> consumer = frame -> {
            synchronized (commitLock) {
                if ("item_done".equals(frame.get("event"))) {
                    PackageResult pr = commitAggregateItem(realRoot, database, frame);
                    switch (pr.status()) {
                        case AGGREGATED -> aggregated.add(pr);
                        case ALREADY_READY -> alreadyReady.add(pr);
                        case FALLBACK_DOWNLOAD -> fallbackDownloads.add(pr);
                        case ERROR -> errors.add(pr);
                        default -> {}
                    }
                    return;
                }
                if (onProgress != null && frame.containsKey("phase")) {
                    onProgress.accept(frame);
                }
            }
        };

        Map<String, Object> result = router.execute(
                exec,
                realRoot,
                "storage.aggregate_batch",
                payload,
                Duration.ofMinutes(60),
                consumer,
                this::executeDataSideAggregate);

        int skippedIncomplete = result.get("skipped_incomplete") instanceof Number n ? n.intValue() : 0;
        int skippedNoArchive = result.get("skipped_no_archive") instanceof Number n ? n.intValue() : 0;
        return new BatchResult(
                List.copyOf(aggregated),
                List.copyOf(alreadyReady),
                List.copyOf(fallbackDownloads),
                skippedIncomplete,
                skippedNoArchive,
                List.copyOf(errors),
                elapsedMs(startNanos));
    }

    @SuppressWarnings("unchecked")
    private PackageResult commitAggregateItem(Path realRoot, Path database, Map<String, Object> frame) {
        Status status = Status.valueOf(String.valueOf(frame.get("status")));
        String scope = Objects.toString(frame.get("scope"), "");
        String period = Objects.toString(frame.get("period"), "");
        String descriptorPath = Objects.toString(frame.get("descriptor_path"), "");
        Map<String, Object> descriptor = frame.get("descriptor") instanceof Map<?, ?> m
                ? (Map<String, Object>) m : null;
        Map<String, Object> entry = frame.get("entry") instanceof Map<?, ?> m
                ? (Map<String, Object>) m : null;
        List<String> usedChildren = frame.get("used_children") instanceof List<?> raw
                ? raw.stream().map(String::valueOf).toList() : List.of();
        String reason = frame.get("reason") instanceof String s ? s : null;
        long durationMs = frame.get("duration_ms") instanceof Number n ? n.longValue() : 0L;

        if ((status == Status.AGGREGATED || (status == Status.ALREADY_READY && Boolean.TRUE.equals(frame.get("needs_commit"))))
                && entry != null) {
            long size = frame.get("size") instanceof Number n ? n.longValue() : -1L;
            long mtimeNs = frame.get("mtime_ns") instanceof Number n ? n.longValue() : 0L;
            String method = frame.get("verification_method") instanceof String s ? s : "full";
            String sha256 = frame.get("sha256") instanceof String s ? s : null;
            String expectedId = EntryContract.storageId(entry);
            String supersededHash = frame.get("superseded_hash") instanceof String s ? s : null;
            String dayKey = frame.get("day_key") instanceof String s ? s : null;
            try {
                if (supersededHash != null && !supersededHash.isBlank()
                        && !supersededHash.equals(expectedId)
                        && dayKey != null && !dayKey.isBlank()) {
                    verificationStorage.invalidateActive(database, scope, dayKey, supersededHash);
                }
                entry = snapshots.commitDataSideAdopted(realRoot, entry, size, mtimeNs, method, sha256);
            } catch (IOException | RuntimeException commitErr) {
                return new PackageResult(
                        Status.FALLBACK_DOWNLOAD, scope, period, descriptorPath, descriptor, null, usedChildren,
                        "activation_failed: " + commitErr.getMessage(), durationMs);
            }
        }
        return new PackageResult(status, scope, period, descriptorPath, descriptor, entry, usedChildren, reason, durationMs);
    }

    /**
     * Unified data-side archive aggregation handler executed verbatim in BOTH local mode (via
     * {@link ExecutionRouter}) and remote SSH mode (via {@code DataLocalWorker}).
     *
     * <p>Performs descriptor discovery, target cache checks, child discovery, child Parquet footer
     * verification, single-pass RowGroup concatenation + SHA-256 + BT v1 hashing, and atomic
     * snapshot/visible installation strictly on the data host. Never touches SQLite.
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> executeDataSideAggregate(
            Path realRoot,
            Map<String, Object> payload,
            int ioConcurrency,
            Consumer<Map<String, Object>> onProgress) throws IOException {
        long startNanos = System.nanoTime();
        String scopeFilter = payload.get("scope_filter") instanceof String s && !s.isBlank() ? s : null;
        String singleDescriptor = payload.get("descriptor_path") instanceof String s && !s.isBlank() ? s : null;
        Map<String, List<Map<String, Object>>> activeByScope = payload.get("active_by_scope") instanceof Map<?, ?> m
                ? (Map<String, List<Map<String, Object>>>) m : Map.of();

        var byScope = new TreeMap<String, List<String>>();
        if (singleDescriptor != null) {
            String scope = safeScope(singleDescriptor);
            byScope.computeIfAbsent(scope, ignored -> new ArrayList<>()).add(singleDescriptor);
        } else {
            List<String> allDescriptors = LocalCatalogFiles.paths(realRoot, scopeFilter, ".parquet.json");
            for (String descriptorPath : allDescriptors) {
                String period = periodFromDescriptorPath(descriptorPath);
                if (period.length() != 4 && period.length() != 6) continue;
                String scope = safeScope(descriptorPath);
                if (scope.isEmpty()) continue;
                byScope.computeIfAbsent(scope, ignored -> new ArrayList<>()).add(descriptorPath);
            }
        }

        int totalTargets = byScope.values().stream().mapToInt(List::size).sum();
        int doneTargets = 0;
        int skippedIncomplete = 0;
        int skippedNoArchive = 0;
        int aggregatedCount = 0;
        int alreadyReadyCount = 0;
        int fallbackCount = 0;
        int errorCount = 0;

        for (var entry : byScope.entrySet()) {
            if (Thread.currentThread().isInterrupted()) break;
            String scope = entry.getKey();
            List<String> targets = entry.getValue();
            // Prioritize year archives (len 4) before month archives (len 6), then chronological order.
            targets.sort(Comparator
                    .comparingInt((String p) -> periodFromDescriptorPath(p).length())
                    .thenComparing(LocalArchiveAggregator::periodFromDescriptorPath));
            List<Map<String, Object>> scopeActive = activeByScope.getOrDefault(scope, List.of());
            var activeByFile = new LinkedHashMap<String, Map<String, Object>>(scopeActive.size());
            for (var rec : scopeActive) {
                if (rec.get("file") instanceof String f) activeByFile.put(f, rec);
            }

            var readyYears = new ArrayList<String>();
            for (String descriptorPath : targets) {
                if (Thread.currentThread().isInterrupted()) break;
                String period = periodFromDescriptorPath(descriptorPath);
                if (singleDescriptor == null && period.length() == 6 && readyYears.contains(period.substring(0, 4))) {
                    doneTargets++;
                    continue;
                }
                if (onProgress != null) {
                    var prog = new LinkedHashMap<String, Object>();
                    prog.put("phase", "aggregating");
                    prog.put("done", doneTargets);
                    prog.put("total", totalTargets);
                    prog.put("percent", totalTargets > 0 ? Math.min(100, (int) Math.round(doneTargets * 100.0 / totalTargets)) : 0);
                    prog.put("current", descriptorPath);
                    onProgress.accept(prog);
                }

                Map<String, Object> item = aggregateSingleDataSide(realRoot, descriptorPath, scopeActive, activeByFile);
                Status status = Status.valueOf(String.valueOf(item.get("status")));
                switch (status) {
                    case AGGREGATED -> {
                        aggregatedCount++;
                        if (period.length() == 4) readyYears.add(period);
                        emitItem(onProgress, item);
                    }
                    case ALREADY_READY -> {
                        alreadyReadyCount++;
                        if (period.length() == 4) readyYears.add(period);
                        emitItem(onProgress, item);
                    }
                    case FALLBACK_DOWNLOAD -> {
                        fallbackCount++;
                        emitItem(onProgress, item);
                    }
                    case ERROR -> {
                        errorCount++;
                        emitItem(onProgress, item);
                    }
                    case SKIPPED_INCOMPLETE -> skippedIncomplete++;
                    case SKIPPED_NO_ARCHIVE -> skippedNoArchive++;
                }
                doneTargets++;
            }
        }

        var summary = new LinkedHashMap<String, Object>();
        summary.put("aggregated_count", aggregatedCount);
        summary.put("already_ready_count", alreadyReadyCount);
        summary.put("fallback_count", fallbackCount);
        summary.put("error_count", errorCount);
        summary.put("skipped_incomplete", skippedIncomplete);
        summary.put("skipped_no_archive", skippedNoArchive);
        summary.put("elapsed_ms", elapsedMs(startNanos));
        return summary;
    }

    private static void emitItem(Consumer<Map<String, Object>> onProgress, Map<String, Object> item) {
        if (onProgress == null) return;
        var event = new LinkedHashMap<>(item);
        event.put("event", "item_done");
        onProgress.accept(event);
    }

    private Map<String, Object> aggregateSingleDataSide(
            Path realRoot,
            String descriptorPath,
            List<Map<String, Object>> scopeActive,
            Map<String, Map<String, Object>> activeByFile) {
        long startNanos = System.nanoTime();
        String fallbackScope = safeScope(descriptorPath);
        String fallbackPeriod = periodFromDescriptorPath(descriptorPath);
        Map<String, Object> descriptor;
        try {
            descriptor = catalog.visiblePackage(realRoot, descriptorPath);
        } catch (IOException | IllegalArgumentException bad) {
            return aggItem(Status.ERROR, fallbackScope, fallbackPeriod, descriptorPath, null, null,
                    List.of(), bad.getMessage(), elapsedMs(startNanos));
        }
        if (descriptor == null) {
            return aggItem(Status.SKIPPED_NO_ARCHIVE, fallbackScope, fallbackPeriod, descriptorPath,
                    null, null, List.of(), "descriptor_missing", elapsedMs(startNanos));
        }
        String scope = CatalogManifest.requireScope(descriptor);
        String period = (String) descriptor.get("period");
        if (period == null || (period.length() != 4 && period.length() != 6)) {
            return aggItem(Status.SKIPPED_NO_ARCHIVE, scope, Objects.toString(period, ""), descriptorPath,
                    descriptor, null, List.of(), "not_an_archive", elapsedMs(startNanos));
        }

        String magnet = descriptor.get("magnet") instanceof String m && !m.isBlank() ? m : null;
        String expectedSha256 = descriptor.get("sha256") instanceof String s && !s.isBlank()
                ? s.toLowerCase(Locale.ROOT)
                : null;
        long expectedSize = descriptor.get("size_bytes") instanceof Number n ? n.longValue() : -1L;
        long expectedRows = descriptor.get("rows") instanceof Number n ? n.longValue() : -1L;
        boolean hasMagnet = magnet != null;
        if (!hasMagnet && expectedSha256 == null) {
            return aggItem(Status.SKIPPED_NO_ARCHIVE, scope, period, descriptorPath, descriptor, null,
                    List.of(), "no_verification_digest", elapsedMs(startNanos));
        }

        String expectedId;
        try {
            expectedId = hasMagnet
                    ? MagnetParser.parse(magnet).identity()
                    : EntryContract.contentIdentity(expectedSha256);
        } catch (IllegalArgumentException badMagnet) {
            return aggItem(Status.ERROR, scope, period, descriptorPath, descriptor, null,
                    List.of(), "invalid_magnet: " + badMagnet.getMessage(), elapsedMs(startNanos));
        }
        String btInfoHash = EntryContract.isBtInfoHash(expectedId) ? expectedId : null;
        var bounds = CatalogManifest.bounds(period);
        String dayKey = bounds.kind() + ":" + period;
        String dataRel = (String) descriptor.get("file");
        Map<String, Object> previousActive = activeByFile.get(dataRel);

        try {
            // 1. Fast-path: if target archive already exists locally and passes cache or single-pass check, do not re-aggregate.
            Path visibleTarget = LocalFileEvidence.checked(realRoot, dataRel);
            var existingStamp = LocalFileEvidence.stamp(visibleTarget);
            if (existingStamp != null) {
                long actualSize = existingStamp.get(2).longValue();
                long actualMtime = existingStamp.get(3).longValue();
                if (isTargetCacheValid(realRoot, visibleTarget, previousActive, expectedId, expectedSha256,
                        expectedSize, actualSize, actualMtime, hasMagnet)) {
                    Map<String, Object> readyEntry = LocalPackageAdoption.buildEntry(descriptor, expectedId);
                    var item = aggItem(Status.ALREADY_READY, scope, period, descriptorPath, descriptor, readyEntry,
                            List.of(), null, elapsedMs(startNanos));
                    item.put("needs_commit", false);
                    return item;
                }
                FileVerificationResult existingCheck = validator.verify(FileVerificationRequest.full(
                        realRoot, visibleTarget, btInfoHash, expectedSha256,
                        expectedSize > 0 ? expectedSize : null, hasMagnet));
                if (existingCheck.valid()) {
                    Path immutable = LocalFileEvidence.checked(
                            realRoot, ".state/history/" + expectedId + "/" + visibleTarget.getFileName());
                    if (!Files.isRegularFile(immutable, LinkOption.NOFOLLOW_LINKS)
                            || !Files.isSameFile(visibleTarget, immutable)) {
                        FileOperations.atomicLink(visibleTarget, immutable, false);
                    }
                    var afterStamp = LocalFileEvidence.stamp(visibleTarget);
                    if (afterStamp != null && existingStamp.subList(0, 4).equals(afterStamp.subList(0, 4))) {
                        Map<String, Object> readyEntry = LocalPackageAdoption.buildEntry(descriptor, expectedId);
                        var item = aggItem(Status.ALREADY_READY, scope, period, descriptorPath, descriptor, readyEntry,
                                List.of(), null, elapsedMs(startNanos));
                        item.put("needs_commit", true);
                        item.put("size", actualSize);
                        item.put("mtime_ns", actualMtime);
                        item.put("day_key", dayKey);
                        item.put("verification_method", expectedSha256 != null ? "full" : "bt");
                        if (expectedSha256 != null) item.put("sha256", expectedSha256);
                        else if (existingCheck.actualSha256() != null) item.put("sha256", existingCheck.actualSha256());
                        if (previousActive != null && previousActive.get("hash") instanceof String prevHash
                                && !expectedId.equals(prevHash)) {
                            item.put("superseded_hash", prevHash);
                        }
                        return item;
                    }
                }
            }

            // 2. Discover local children (both active records and direct disk scan) on the data host.
            TreeMap<String, Long> requiredDays = extractRequiredDays(descriptor);
            if (requiredDays.isEmpty()) {
                return aggItem(Status.SKIPPED_NO_ARCHIVE, scope, period, descriptorPath, descriptor, null,
                        List.of(), "no_positive_days", elapsedMs(startNanos));
            }
            Map<String, Path> localChildren = discoverLocalChildrenDataSide(realRoot, scopeActive, scope, period);
            if (localChildren.isEmpty()) {
                return aggItem(Status.SKIPPED_INCOMPLETE, scope, period, descriptorPath, descriptor, null,
                        List.of(), "no_local_children", elapsedMs(startNanos));
            }

            // 3. Validate child Parquet footers & minute indices locally on data host.
            ChildCover cover = selectChildCover(period, requiredDays, localChildren);
            if (cover.kind() == CoverKind.INCOMPLETE) {
                return aggItem(Status.SKIPPED_INCOMPLETE, scope, period, descriptorPath, descriptor, null,
                        List.of(), cover.reason(), elapsedMs(startNanos));
            }
            if (cover.kind() == CoverKind.MISMATCH) {
                return aggItem(Status.FALLBACK_DOWNLOAD, scope, period, descriptorPath, descriptor, null,
                        cover.periods(), cover.reason(), elapsedMs(startNanos));
            }

            // 4. Losslessly concatenate children on data host while streaming BOTH SHA-256 and BT v1 pieces!
            Path stagingRoot = LocalFileEvidence.checked(realRoot, ".state/staging");
            Files.createDirectories(stagingRoot);
            Path workDir = Files.createTempDirectory(stagingRoot, "aggregate-");
            Path stagedFile = workDir.resolve(period + ".parquet");
            try {
                ParquetConcatenator.ConcatTorrentResult concat;
                try {
                    concat = ParquetConcatenator.concatenateWithTorrent(
                            cover.paths(), stagedFile, SinglePassTorrentHash.DEFAULT_PIECE_SIZE, "FreeQuantDB");
                } catch (IllegalArgumentException | IOException failedConcat) {
                    return aggItem(Status.FALLBACK_DOWNLOAD, scope, period, descriptorPath, descriptor, null,
                            cover.periods(), "concat_failed: " + failedConcat.getMessage(), elapsedMs(startNanos));
                }

                if (expectedRows > 0 && concat.rows() != expectedRows) {
                    return aggItem(Status.FALLBACK_DOWNLOAD, scope, period, descriptorPath, descriptor, null,
                            cover.periods(), "rows_mismatch", elapsedMs(startNanos));
                }
                if (expectedSize > 0 && concat.sizeBytes() != expectedSize) {
                    return aggItem(Status.FALLBACK_DOWNLOAD, scope, period, descriptorPath, descriptor, null,
                            cover.periods(), "size_mismatch", elapsedMs(startNanos));
                }
                if (expectedSha256 != null && !expectedSha256.equalsIgnoreCase(concat.sha256())) {
                    return aggItem(Status.FALLBACK_DOWNLOAD, scope, period, descriptorPath, descriptor, null,
                            cover.periods(), "sha256_mismatch", elapsedMs(startNanos));
                }
                if (hasMagnet && !expectedId.equals(concat.infoHash())) {
                    return aggItem(Status.FALLBACK_DOWNLOAD, scope, period, descriptorPath, descriptor, null,
                            cover.periods(), "bt_identity_mismatch", elapsedMs(startNanos));
                }
                // Validate streamed .btmeta purely in Java before materializing.
                if (hasMagnet) {
                    SinglePassTorrentHash.parseAndValidateMeta(
                            concat.btMetaBytes(), expectedId, stagedFile.getFileName().toString(), concat.sizeBytes());
                }

                Map<String, Object> entry = LocalPackageAdoption.buildEntry(descriptor, expectedId);
                if (entry == null) {
                    return aggItem(Status.ERROR, scope, period, descriptorPath, descriptor, null,
                            cover.periods(), "entry_build_failed", elapsedMs(startNanos));
                }

                // 5. Atomically materialize .btmeta, immutable history snapshot, and visible file on data host.
                Path immutablePath = LocalFileEvidence.checked(
                        realRoot, ".state/history/" + expectedId + "/" + stagedFile.getFileName());
                if (hasMagnet) {
                    Path metaPath = LocalFileEvidence.checked(
                            realRoot, ".state/history/" + expectedId + "/" + stagedFile.getFileName() + ".btmeta");
                    FileOperations.writeAtomic(metaPath, concat.btMetaBytes(), false);
                }
                FileOperations.atomicLink(stagedFile, immutablePath, false);
                FileOperations.atomicLink(immutablePath, visibleTarget, false);

                var installedStamp = LocalFileEvidence.stamp(visibleTarget);
                if (installedStamp == null || installedStamp.get(2).longValue() != concat.sizeBytes()) {
                    throw new IOException("Installed archive file size mismatch after atomic link");
                }

                var item = aggItem(Status.AGGREGATED, scope, period, descriptorPath, descriptor, entry,
                        cover.periods(), null, elapsedMs(startNanos));
                item.put("size", concat.sizeBytes());
                item.put("mtime_ns", installedStamp.get(3).longValue());
                item.put("day_key", dayKey);
                item.put("verification_method", expectedSha256 != null ? "full" : "bt");
                item.put("sha256", concat.sha256());
                if (previousActive != null && previousActive.get("hash") instanceof String prevHash
                        && !expectedId.equals(prevHash)) {
                    item.put("superseded_hash", prevHash);
                }
                return item;
            } finally {
                deleteQuietly(workDir);
            }
        } catch (IOException | RuntimeException installError) {
            return aggItem(Status.FALLBACK_DOWNLOAD, scope, period, descriptorPath, descriptor, null,
                    List.of(), "activation_failed: " + installError.getMessage(), elapsedMs(startNanos));
        }
    }

    private static boolean isTargetCacheValid(
            Path realRoot,
            Path visible,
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
                realRoot, ".state/history/" + expectedId + "/" + visible.getFileName());
        var immutableStamp = LocalFileEvidence.stamp(immutable);
        if (immutableStamp == null
                || immutableStamp.get(2).longValue() != actualSize
                || !LocalFileEvidence.sameMtime(immutableStamp.get(3).longValue(), actualMtime)) {
            return false;
        }
        if (hasMagnet) {
            Path meta = LocalFileEvidence.checked(
                    realRoot, ".state/history/" + expectedId + "/" + visible.getFileName() + ".btmeta");
            if (!Files.isRegularFile(meta, LinkOption.NOFOLLOW_LINKS)) return false;
        }
        return true;
    }

    private static Map<String, Object> aggItem(
            Status status,
            String scope,
            String period,
            String descriptorPath,
            Map<String, Object> descriptor,
            Map<String, Object> entry,
            List<String> usedChildren,
            String reason,
            long durationMs) {
        var map = new LinkedHashMap<String, Object>();
        map.put("status", status.name());
        map.put("scope", scope);
        map.put("period", period);
        map.put("descriptor_path", descriptorPath);
        if (descriptor != null) map.put("descriptor", descriptor);
        if (entry != null) map.put("entry", entry);
        map.put("used_children", usedChildren);
        if (reason != null) map.put("reason", reason);
        map.put("duration_ms", durationMs);
        return map;
    }

    /**
     * Discover all strictly covered child Parquet files for {@code (scope, parentPeriod)} from
     * both active records and on-disk {@code data/<scope>/} directories strictly on the data host.
     */
    private static Map<String, Path> discoverLocalChildrenDataSide(
            Path realRoot, List<Map<String, Object>> scopeActive, String scope, String parentPeriod)
            throws IOException {
        var found = new TreeMap<String, Path>();
        for (var record : scopeActive) {
            String fileRel = record.get("file") instanceof String f ? f : null;
            String hash = record.get("hash") instanceof String h ? h : null;
            String childPeriod = periodFromDataRel(fileRel);
            if (!isStrictlyCoveredChildPeriod(parentPeriod, childPeriod)) continue;
            Path visible = LocalFileEvidence.checked(realRoot, fileRel);
            if (Files.isRegularFile(visible, LinkOption.NOFOLLOW_LINKS)) {
                found.put(childPeriod, visible);
                continue;
            }
            if (hash != null && !hash.isBlank()) {
                Path immutable = LocalFileEvidence.checked(
                        realRoot, ".state/history/" + hash + "/" + visible.getFileName());
                if (Files.isRegularFile(immutable, LinkOption.NOFOLLOW_LINKS)) {
                    found.put(childPeriod, immutable);
                }
            }
        }
        for (Path diskFile : findDiskChildFiles(realRoot, scope, parentPeriod)) {
            String name = diskFile.getFileName().toString();
            String childPeriod = name.substring(0, name.length() - ".parquet".length());
            found.putIfAbsent(childPeriod, diskFile);
        }
        return found;
    }

    /**
     * Scan {@code data/<scope>/YYYY[/MM]} for any regular {@code .parquet} files strictly covered
     * by {@code parentPeriod}. Shared with redundant-child cleanup.
     */
    public static List<Path> findDiskChildFiles(Path realRoot, String scope, String parentPeriod) throws IOException {
        if (parentPeriod == null || (parentPeriod.length() != 4 && parentPeriod.length() != 6)) {
            return List.of();
        }
        String year = parentPeriod.substring(0, 4);
        String relBase = parentPeriod.length() == 6
                ? "data/" + scope + "/" + year + "/" + parentPeriod.substring(4, 6)
                : "data/" + scope + "/" + year;
        Path baseDir = LocalFileEvidence.checked(realRoot, relBase);
        if (!Files.isDirectory(baseDir, LinkOption.NOFOLLOW_LINKS)) {
            return List.of();
        }
        var result = new ArrayList<Path>();
        int maxDepth = parentPeriod.length() == 4 ? 2 : 1;
        try (var stream = Files.walk(baseDir, maxDepth)) {
            stream.filter(p -> Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS))
                    .forEach(p -> {
                        String name = p.getFileName().toString();
                        if (!name.endsWith(".parquet")) return;
                        String childPeriod = name.substring(0, name.length() - ".parquet".length());
                        if (!isStrictlyCoveredChildPeriod(parentPeriod, childPeriod)) return;
                        String expectedRel = "data/" + CatalogManifest.filePath(scope, childPeriod);
                        try {
                            Path canonical = LocalFileEvidence.checked(realRoot, expectedRel);
                            if (canonical.equals(p.toAbsolutePath().normalize())) {
                                result.add(p);
                            }
                        } catch (IOException | IllegalArgumentException ignored) {
                            // Skip non-canonical paths.
                        }
                    });
        }
        result.sort(Comparator.comparing(p -> p.getFileName().toString()));
        return result;
    }

    /** Return true iff {@code childPeriod} is a strictly smaller natural partition inside {@code parentPeriod}. */
    public static boolean isStrictlyCoveredChildPeriod(String parentPeriod, String childPeriod) {
        if (parentPeriod == null || childPeriod == null) return false;
        if (parentPeriod.length() == 4) {
            return (childPeriod.length() == 6 || childPeriod.length() == 8)
                    && childPeriod.startsWith(parentPeriod)
                    && isValidPeriod(childPeriod);
        }
        if (parentPeriod.length() == 6) {
            return childPeriod.length() == 8
                    && childPeriod.startsWith(parentPeriod)
                    && isValidPeriod(childPeriod);
        }
        return false;
    }

    private enum CoverKind { READY, INCOMPLETE, MISMATCH }
    private record ChildCover(CoverKind kind, List<Path> paths, List<String> periods, String reason) {}

    private ChildCover selectChildCover(
            String parentPeriod, TreeMap<String, Long> requiredDays, Map<String, Path> localChildren) {
        if (parentPeriod.length() == 6) {
            return selectMonthCover(requiredDays, localChildren);
        }
        var daysByMonth = new TreeMap<String, TreeMap<String, Long>>();
        for (var entry : requiredDays.entrySet()) {
            String ym = entry.getKey().substring(0, 7).replace("-", "");
            daysByMonth.computeIfAbsent(ym, ignored -> new TreeMap<>()).put(entry.getKey(), entry.getValue());
        }
        var selectedPaths = new ArrayList<Path>();
        var selectedPeriods = new ArrayList<String>();
        String mismatchReason = null;

        for (var monthEntry : daysByMonth.entrySet()) {
            String ym = monthEntry.getKey();
            TreeMap<String, Long> monthDays = monthEntry.getValue();
            Path monthFile = localChildren.get(ym);
            boolean monthPresent = monthFile != null;
            if (monthPresent) {
                String check = validateMultiDayChild(monthFile, monthDays);
                if (check == null) {
                    selectedPaths.add(monthFile);
                    selectedPeriods.add(ym);
                    continue;
                }
                ChildCover dayFallback = selectMonthCover(monthDays, localChildren);
                if (dayFallback.kind() == CoverKind.READY) {
                    selectedPaths.addAll(dayFallback.paths());
                    selectedPeriods.addAll(dayFallback.periods());
                    continue;
                }
                if (mismatchReason == null) mismatchReason = check;
                selectedPeriods.add(ym);
                continue;
            }
            ChildCover dayCover = selectMonthCover(monthDays, localChildren);
            if (dayCover.kind() == CoverKind.INCOMPLETE) {
                return new ChildCover(CoverKind.INCOMPLETE, List.of(), List.of(), "missing_month_" + ym);
            }
            if (dayCover.kind() == CoverKind.MISMATCH) {
                if (mismatchReason == null) mismatchReason = dayCover.reason();
                selectedPeriods.addAll(dayCover.periods());
                continue;
            }
            selectedPaths.addAll(dayCover.paths());
            selectedPeriods.addAll(dayCover.periods());
        }
        if (mismatchReason != null) {
            return new ChildCover(CoverKind.MISMATCH, List.of(), selectedPeriods, mismatchReason);
        }
        return new ChildCover(CoverKind.READY, selectedPaths, selectedPeriods, null);
    }

    private ChildCover selectMonthCover(TreeMap<String, Long> requiredDays, Map<String, Path> localChildren) {
        var paths = new ArrayList<Path>(requiredDays.size());
        var periods = new ArrayList<String>(requiredDays.size());
        String mismatchReason = null;
        for (var entry : requiredDays.entrySet()) {
            String isoDay = entry.getKey();
            long expectedRows = entry.getValue();
            String dayPeriod = isoDay.replace("-", "");
            Path file = localChildren.get(dayPeriod);
            if (file == null) {
                return new ChildCover(CoverKind.INCOMPLETE, List.of(), List.of(), "missing_day_" + dayPeriod);
            }
            periods.add(dayPeriod);
            String check = validateSingleDayChild(file, isoDay, expectedRows);
            if (check != null) {
                if (mismatchReason == null) mismatchReason = check;
            } else {
                paths.add(file);
            }
        }
        if (mismatchReason != null) {
            return new ChildCover(CoverKind.MISMATCH, List.of(), periods, mismatchReason);
        }
        return new ChildCover(CoverKind.READY, paths, periods, null);
    }

    private String validateSingleDayChild(Path file, String expectedDay, long expectedRows) {
        try {
            ParquetMetadata footer = ParquetAccess.footer(file);
            long actualRows = totalRows(footer);
            if (actualRows != expectedRows) {
                return "child_rows_mismatch:" + expectedDay;
            }
            Map<String, Long> minuteDays = ParquetConcatenator.minuteIndexDayRows(footer);
            if (minuteDays != null) {
                if (minuteDays.size() != 1 || !Objects.equals(minuteDays.get(expectedDay), expectedRows)) {
                    return "child_minute_index_mismatch:" + expectedDay;
                }
            }
            return null;
        } catch (IOException | RuntimeException corrupt) {
            return "child_unreadable:" + expectedDay;
        }
    }

    private String validateMultiDayChild(Path file, TreeMap<String, Long> expectedDays) {
        try {
            ParquetMetadata footer = ParquetAccess.footer(file);
            long expectedTotal = expectedDays.values().stream().mapToLong(Long::longValue).sum();
            long actualRows = totalRows(footer);
            if (actualRows != expectedTotal) {
                return "child_month_rows_mismatch";
            }
            Map<String, Long> minuteDays = ParquetConcatenator.minuteIndexDayRows(footer);
            if (minuteDays != null && !minuteDays.equals(expectedDays)) {
                return "child_month_minute_index_mismatch";
            }
            return null;
        } catch (IOException | RuntimeException corrupt) {
            return "child_month_unreadable";
        }
    }

    private static long totalRows(ParquetMetadata footer) {
        long rows = 0L;
        for (BlockMetaData block : footer.getBlocks()) {
            rows += block.getRowCount();
        }
        return rows;
    }

    private static TreeMap<String, Long> extractRequiredDays(Map<String, Object> descriptor) {
        var result = new TreeMap<String, Long>();
        if (descriptor.get("daily_rows") instanceof Map<?, ?> raw) {
            for (var entry : raw.entrySet()) {
                if (entry.getKey() instanceof String day && entry.getValue() instanceof Number n && n.longValue() > 0) {
                    result.put(day, n.longValue());
                }
            }
        }
        return result;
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

    private static String periodFromDataRel(String fileRel) {
        if (fileRel == null) return null;
        int slash = fileRel.lastIndexOf('/');
        String name = slash >= 0 ? fileRel.substring(slash + 1) : fileRel;
        return name.endsWith(".parquet") ? name.substring(0, name.length() - 8) : null;
    }

    private static boolean isValidPeriod(String period) {
        try {
            CatalogManifest.bounds(period);
            return true;
        } catch (IllegalArgumentException bad) {
            return false;
        }
    }

    private static String safeScope(String descriptorPath) {
        try {
            return CatalogManifest.scopeOfPackage(descriptorPath);
        } catch (IllegalArgumentException ignored) {
            return "";
        }
    }

    private static long elapsedMs(long startNanos) {
        return Math.max(0L, (System.nanoTime() - startNanos) / 1_000_000L);
    }

    private static void deleteQuietly(Path directory) {
        if (directory == null || !Files.exists(directory, LinkOption.NOFOLLOW_LINKS)) return;
        try {
            Files.walkFileTree(directory, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                    Files.deleteIfExists(file);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path dir, IOException err) throws IOException {
                    Files.deleteIfExists(dir);
                    return FileVisitResult.CONTINUE;
                }
            });
        } catch (IOException ignored) {
            // Best-effort temp cleanup.
        }
    }
}
