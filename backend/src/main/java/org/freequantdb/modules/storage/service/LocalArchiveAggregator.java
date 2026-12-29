package org.freequantdb.modules.storage.service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.execution.ExecutionConfig;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.infrastructure.metainfo.MagnetParser;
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
 * <p>Assembles complete official monthly and yearly archives strictly upward
 * ({@code day -> month -> year} or {@code day + month -> year}) without ever splitting larger
 * archives or hardcoding market calendars. Outputs must pass full official SHA-256 and BitTorrent
 * v1 verification before atomic activation; hash mismatches fall back to official BitTorrent
 * downloads rather than fabricating identities or leaving unverified files.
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
        return aggregateDescriptors(root, null, exec);
    }

    /** Scan one scope in the catalog and aggregate eligible year/month archives (year before month). */
    public BatchResult aggregateScope(Path root, String scope, ExecutionConfig exec) throws IOException {
        return aggregateDescriptors(root, CatalogManifest.validateScope(scope), exec);
    }

    private BatchResult aggregateDescriptors(Path root, String scopeFilter, ExecutionConfig exec) throws IOException {
        long startNanos = System.nanoTime();
        Path realRoot = root.toRealPath();
        ensureDatabase(realRoot);
        List<String> allDescriptors = LocalCatalogFiles.paths(realRoot, scopeFilter, ".parquet.json");
        var byScope = new TreeMap<String, List<String>>();
        for (String descriptorPath : allDescriptors) {
            String period = periodFromDescriptorPath(descriptorPath);
            if (period.length() != 4 && period.length() != 6) continue;
            String scope = safeScope(descriptorPath);
            if (scope.isEmpty()) continue;
            byScope.computeIfAbsent(scope, ignored -> new ArrayList<>()).add(descriptorPath);
        }

        var aggregated = new ArrayList<PackageResult>();
        var alreadyReady = new ArrayList<PackageResult>();
        var fallbackDownloads = new ArrayList<PackageResult>();
        var errors = new ArrayList<PackageResult>();
        int skippedIncomplete = 0;
        int skippedNoArchive = 0;

        for (var entry : byScope.entrySet()) {
            if (Thread.currentThread().isInterrupted()) break;
            List<String> targets = entry.getValue();
            // Prioritize year archives (len 4) before month archives (len 6), then chronological order.
            targets.sort(Comparator
                    .comparingInt((String p) -> periodFromDescriptorPath(p).length())
                    .thenComparing(LocalArchiveAggregator::periodFromDescriptorPath));
            var readyYears = new ArrayList<String>();
            for (String descriptorPath : targets) {
                if (Thread.currentThread().isInterrupted()) break;
                String period = periodFromDescriptorPath(descriptorPath);
                if (period.length() == 6 && readyYears.contains(period.substring(0, 4))) {
                    continue;
                }
                PackageResult outcome = tryAggregatePackage(realRoot, descriptorPath, exec);
                switch (outcome.status()) {
                    case AGGREGATED -> {
                        aggregated.add(outcome);
                        if (period.length() == 4) readyYears.add(period);
                    }
                    case ALREADY_READY -> {
                        alreadyReady.add(outcome);
                        if (period.length() == 4) readyYears.add(period);
                    }
                    case FALLBACK_DOWNLOAD -> fallbackDownloads.add(outcome);
                    case SKIPPED_INCOMPLETE -> skippedIncomplete++;
                    case SKIPPED_NO_ARCHIVE -> skippedNoArchive++;
                    case ERROR -> errors.add(outcome);
                }
            }
        }
        return new BatchResult(
                List.copyOf(aggregated),
                List.copyOf(alreadyReady),
                List.copyOf(fallbackDownloads),
                skippedIncomplete,
                skippedNoArchive,
                List.copyOf(errors),
                elapsedMs(startNanos));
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
            PackageResult result = aggregateSingle(realRoot, descriptorPath, exec);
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

    private PackageResult aggregateSingle(Path realRoot, String descriptorPath, ExecutionConfig exec)
            throws IOException {
        long startNanos = System.nanoTime();
        Path database = ensureDatabase(realRoot);
        Map<String, Object> descriptor;
        try {
            descriptor = catalog.visiblePackage(realRoot, descriptorPath);
        } catch (IOException | IllegalArgumentException bad) {
            return new PackageResult(Status.ERROR, safeScope(descriptorPath), periodFromDescriptorPath(descriptorPath),
                    descriptorPath, null, null, List.of(), bad.getMessage(), elapsedMs(startNanos));
        }
        if (descriptor == null) {
            return new PackageResult(Status.SKIPPED_NO_ARCHIVE, safeScope(descriptorPath),
                    periodFromDescriptorPath(descriptorPath), descriptorPath, null, null, List.of(),
                    "descriptor_missing", elapsedMs(startNanos));
        }
        String scope = CatalogManifest.requireScope(descriptor);
        String period = (String) descriptor.get("period");
        if (period == null || (period.length() != 4 && period.length() != 6)) {
            return new PackageResult(Status.SKIPPED_NO_ARCHIVE, scope, Objects.toString(period, ""),
                    descriptorPath, descriptor, null, List.of(), "not_an_archive", elapsedMs(startNanos));
        }

        String magnet = descriptor.get("magnet") instanceof String m && !m.isBlank() ? m : null;
        String expectedSha256 = descriptor.get("sha256") instanceof String s && !s.isBlank()
                ? s.toLowerCase(Locale.ROOT)
                : null;
        long expectedSize = descriptor.get("size_bytes") instanceof Number n ? n.longValue() : -1L;
        long expectedRows = descriptor.get("rows") instanceof Number n ? n.longValue() : -1L;
        boolean hasMagnet = magnet != null;
        if (!hasMagnet && expectedSha256 == null) {
            return new PackageResult(Status.SKIPPED_NO_ARCHIVE, scope, period, descriptorPath, descriptor, null,
                    List.of(), "no_verification_digest", elapsedMs(startNanos));
        }

        // Fast-path: if the target archive itself already exists locally and passes adoption/cache check, do not re-aggregate.
        var existingAdoption = adoption.adoptPackage(realRoot, descriptorPath);
        if (existingAdoption.status() == LocalPackageAdoption.Status.CACHED
                || existingAdoption.status() == LocalPackageAdoption.Status.ADOPTED) {
            Map<String, Object> readyEntry = LocalPackageAdoption.buildEntry(descriptor, existingAdoption.localHash());
            return new PackageResult(Status.ALREADY_READY, scope, period, descriptorPath, descriptor, readyEntry,
                    List.of(), null, elapsedMs(startNanos));
        }

        TreeMap<String, Long> requiredDays = extractRequiredDays(descriptor);
        if (requiredDays.isEmpty()) {
            return new PackageResult(Status.SKIPPED_NO_ARCHIVE, scope, period, descriptorPath, descriptor, null,
                    List.of(), "no_positive_days", elapsedMs(startNanos));
        }

        Map<String, Path> localChildren = discoverLocalChildren(realRoot, database, scope, period);
        if (localChildren.isEmpty()) {
            return new PackageResult(Status.SKIPPED_INCOMPLETE, scope, period, descriptorPath, descriptor, null,
                    List.of(), "no_local_children", elapsedMs(startNanos));
        }

        ChildCover cover = selectChildCover(period, requiredDays, localChildren);
        if (cover.kind() == CoverKind.INCOMPLETE) {
            return new PackageResult(Status.SKIPPED_INCOMPLETE, scope, period, descriptorPath, descriptor, null,
                    List.of(), cover.reason(), elapsedMs(startNanos));
        }
        if (cover.kind() == CoverKind.MISMATCH) {
            return new PackageResult(Status.FALLBACK_DOWNLOAD, scope, period, descriptorPath, descriptor, null,
                    cover.periods(), cover.reason(), elapsedMs(startNanos));
        }

        // Parse target identity before heavy disk work.
        String expectedId;
        try {
            expectedId = hasMagnet
                    ? MagnetParser.parse(magnet).identity()
                    : EntryContract.contentIdentity(expectedSha256);
        } catch (IllegalArgumentException badMagnet) {
            return new PackageResult(Status.ERROR, scope, period, descriptorPath, descriptor, null,
                    cover.periods(), "invalid_magnet: " + badMagnet.getMessage(), elapsedMs(startNanos));
        }
        String btInfoHash = EntryContract.isBtInfoHash(expectedId) ? expectedId : null;

        Path stagingRoot = LocalFileEvidence.checked(realRoot, ".state/staging");
        Files.createDirectories(stagingRoot);
        Path workDir = Files.createTempDirectory(stagingRoot, "aggregate-");
        Path stagedFile = workDir.resolve(period + ".parquet");
        try {
            ParquetConcatenator.ConcatResult concat;
            try {
                concat = runConcatenation(realRoot, cover.paths(), stagedFile, exec);
            } catch (IllegalArgumentException | IOException failedConcat) {
                return new PackageResult(Status.FALLBACK_DOWNLOAD, scope, period, descriptorPath, descriptor, null,
                        cover.periods(), "concat_failed: " + failedConcat.getMessage(), elapsedMs(startNanos));
            }

            // Fast rejection before BT piece hashing when row count, byte length, or streaming SHA-256 differs.
            if (expectedRows > 0 && concat.rows() != expectedRows) {
                return new PackageResult(Status.FALLBACK_DOWNLOAD, scope, period, descriptorPath, descriptor, null,
                        cover.periods(), "rows_mismatch", elapsedMs(startNanos));
            }
            if (expectedSize > 0 && concat.sizeBytes() != expectedSize) {
                return new PackageResult(Status.FALLBACK_DOWNLOAD, scope, period, descriptorPath, descriptor, null,
                        cover.periods(), "size_mismatch", elapsedMs(startNanos));
            }
            if (expectedSha256 != null && !expectedSha256.equalsIgnoreCase(concat.sha256())) {
                return new PackageResult(Status.FALLBACK_DOWNLOAD, scope, period, descriptorPath, descriptor, null,
                        cover.periods(), "sha256_mismatch", elapsedMs(startNanos));
            }

            // Independent full SHA-256 + BT v1 info_hash/piece verification + atomic .btmeta creation.
            FileVerificationResult verified = validator.verify(FileVerificationRequest.full(
                    realRoot, stagedFile, btInfoHash, expectedSha256,
                    expectedSize > 0 ? expectedSize : null, hasMagnet));
            if (!verified.valid()) {
                return new PackageResult(Status.FALLBACK_DOWNLOAD, scope, period, descriptorPath, descriptor, null,
                        cover.periods(), verified.reason(), elapsedMs(startNanos));
            }

            Map<String, Object> entry = LocalPackageAdoption.buildEntry(descriptor, expectedId);
            if (entry == null) {
                return new PackageResult(Status.ERROR, scope, period, descriptorPath, descriptor, null,
                        cover.periods(), "entry_build_failed", elapsedMs(startNanos));
            }
            var bounds = CatalogManifest.bounds(period);
            String dayKey = bounds.kind() + ":" + period;
            var previousActive = inventory.activeForScopeDay(database, scope, dayKey);
            if (previousActive != null && !expectedId.equals(previousActive.hash())) {
                verificationStorage.invalidateActive(database, scope, dayKey, previousActive.hash());
            }

            String verificationMethod = expectedSha256 != null ? "full" : "bt";
            snapshots.acceptAdopted(
                    realRoot, entry, stagedFile, concat.sizeBytes(), hasMagnet, verificationMethod, concat.sha256());

            return new PackageResult(Status.AGGREGATED, scope, period, descriptorPath, descriptor, entry,
                    cover.periods(), null, elapsedMs(startNanos));
        } catch (IllegalArgumentException | IOException installError) {
            return new PackageResult(Status.FALLBACK_DOWNLOAD, scope, period, descriptorPath, descriptor, null,
                    cover.periods(), "activation_failed: " + installError.getMessage(), elapsedMs(startNanos));
        } finally {
            deleteQuietly(workDir);
        }
    }

    private ParquetConcatenator.ConcatResult runConcatenation(
            Path realRoot, List<Path> inputs, Path stagedFile, ExecutionConfig exec) throws IOException {
        if (exec != null && exec.isSsh()) {
            List<String> relInputs = new ArrayList<>(inputs.size());
            boolean allRelative = true;
            for (Path input : inputs) {
                Path normalized = input.toAbsolutePath().normalize();
                if (!normalized.startsWith(realRoot)) {
                    allRelative = false;
                    break;
                }
                relInputs.add(realRoot.relativize(normalized).toString().replace('\\', '/'));
            }
            Path normalizedOut = stagedFile.toAbsolutePath().normalize();
            if (allRelative && normalizedOut.startsWith(realRoot)) {
                String relOutput = realRoot.relativize(normalizedOut).toString().replace('\\', '/');
                var payload = new LinkedHashMap<String, Object>();
                payload.put("inputs", relInputs);
                payload.put("output", relOutput);
                String rootId = ExecutionRouter.readRootId(realRoot);
                if (rootId != null) payload.put("expected_root_id", rootId);
                Map<String, Object> remote = router.executeRemote(
                        exec, "storage.concatenate", payload, Duration.ofMinutes(30), null);
                return new ParquetConcatenator.ConcatResult(
                        ((Number) remote.get("rows")).longValue(),
                        ((Number) remote.get("row_groups")).intValue(),
                        ((Number) remote.get("size_bytes")).longValue(),
                        String.valueOf(remote.get("sha256")));
            }
        }
        return ParquetConcatenator.concatenate(inputs, stagedFile);
    }

    /**
     * Discover all strictly covered child Parquet files for {@code (scope, parentPeriod)} from
     * both SQLite {@code active} records and on-disk {@code data/<scope>/} directories.
     */
    Map<String, Path> discoverLocalChildren(Path realRoot, Path database, String scope, String parentPeriod)
            throws IOException {
        var found = new TreeMap<String, Path>();

        // 1. SQLite active records (handles files whose catalog descriptors were replaced by parent archive).
        var active = inventory.activeByScope(database, scope);
        for (var record : active.values()) {
            String childPeriod = periodFromDataRel(record.file());
            if (!isStrictlyCoveredChildPeriod(parentPeriod, childPeriod)) continue;
            Path visible = LocalFileEvidence.checked(realRoot, record.file());
            if (Files.isRegularFile(visible, LinkOption.NOFOLLOW_LINKS)) {
                found.put(childPeriod, visible);
                continue;
            }
            Path immutable = LocalFileEvidence.checked(
                    realRoot, ".state/history/" + record.hash() + "/" + visible.getFileName());
            if (Files.isRegularFile(immutable, LinkOption.NOFOLLOW_LINKS)) {
                found.put(childPeriod, immutable);
            }
        }

        // 2. Direct disk scan under data/<scope>/<YYYY>[/<MM>] (recovers files even when SQLite was rebuilt).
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
        // Year target: group positive days by YYYYMM, preferring a valid month file over daily files per month.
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
                // Month file exists locally but failed check; see if valid daily files cover this month instead.
                ChildCover dayFallback = selectMonthCover(monthDays, localChildren);
                if (dayFallback.kind() == CoverKind.READY) {
                    selectedPaths.addAll(dayFallback.paths());
                    selectedPeriods.addAll(dayFallback.periods());
                    continue;
                }
                // Complete local coverage exists for this month, just mismatched/corrupt.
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

    @SuppressWarnings("unchecked")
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
