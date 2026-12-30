package org.freequantdb.modules.storage.service;

import org.freequantdb.modules.catalog.api.CatalogScanHook;
import org.freequantdb.modules.catalog.service.CatalogPresentation;
import org.freequantdb.modules.catalog.service.CatalogTransactions;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.infrastructure.execution.ExecutionConfig;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.market.service.MarketDefinitions;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;

import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;

@Service
public class LocalCatalogScan implements CatalogScanHook {
    private static final int BATCH = 32;
    private final CatalogTransactions transactions;
    private final LocalCatalogFiles files;
    private final PackageEvidenceInspector evidence;
    private final MarketDefinitions market;
    private final AsyncOperations jobs;
    private final ExecutionRouter router;
    private final ExecutorService scanners = Executors.newFixedThreadPool(2);
    private final ExecutorService readers = Executors.newFixedThreadPool(6);
    private final Map<ScanKey, Reads> overlapping = new HashMap<>();

    public LocalCatalogScan(LocalCatalogFiles files, PackageEvidenceInspector evidence, MarketDefinitions market,
                            AsyncOperations jobs, CatalogTransactions transactions, ExecutionRouter router) {
        this.transactions = transactions;
        this.files = files;
        this.evidence = evidence;
        this.market = market;
        this.jobs = jobs;
        this.router = router;
    }

    record ScanKey(Path root, Object stamp, boolean fileStat) {}
    record Directory(List<Path> children, List<String> indexes, List<String> packages) {}
    record Result(Map<String, Object> value, Map<String, Object> issue) {}
    private static final class Reads {
        final Shared<Path,Directory> directories = new Shared<>();
        final Shared<String,Result> indexes = new Shared<>(), packages = new Shared<>();
        int users;
    }

    /** Install a short-lived reservation before I/O; unrelated readers never wait on a hash bucket. */
    private static final class Shared<K,V> {
        private final ConcurrentMap<K,CompletableFuture<V>> values = new ConcurrentHashMap<>();
        V get(K key, Function<K,V> loader) {
            var promise = new CompletableFuture<V>();
            var existing = values.putIfAbsent(key, promise);
            if (existing != null) return existing.join();
            try { promise.complete(loader.apply(key)); }
            catch (RuntimeException | Error error) { promise.completeExceptionally(error); throw error; }
            return promise.join();
        }
    }

    @SdkOperation("catalog.scan_files")
    public CompletableFuture<Map<String,Object>> scanFiles(Map<String, Object> args) {
        return jobs.submit(scanners, () -> {
            try { return Map.of("value", scan(args)); }
            catch (IOException e) { throw new UncheckedIOException(e.getMessage(), e); }
        });
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> scan(Map<String,Object> args) throws IOException {
        Path root = Path.of((String) args.get("root")).toAbsolutePath().normalize();
        boolean readonly = Boolean.TRUE.equals(args.get("readonly"));
        ExecutionConfig exec = args.get("execution_config") instanceof ExecutionConfig cfg ? cfg : null;
        java.util.function.Consumer<Map<String, Object>> onProgress =
                args.get("_progress_consumer") instanceof java.util.function.Consumer<?> c
                        ? (java.util.function.Consumer<Map<String, Object>>) c : null;
        var payload = new LinkedHashMap<String, Object>(args);
        payload.remove("execution_config");
        payload.remove("_progress_consumer");
        payload.remove("root");
        payload.put("readonly", readonly);
        if (readonly) {
            if (router == null) {
                return executeDataSideScan(root.toRealPath(), payload, 6, onProgress);
            }
            return router.execute(
                    exec,
                    root,
                    "catalog.scan",
                    payload,
                    Duration.ofMinutes(15),
                    onProgress,
                    this::executeDataSideScan);
        }
        try (var ignored = transactions.lock(root)) {
            if (router == null) return scanUnderLock(args);
            return router.execute(
                    exec,
                    root,
                    "catalog.scan",
                    payload,
                    Duration.ofMinutes(15),
                    onProgress,
                    this::executeDataSideScan);
        }
    }

    @Override
    public Map<String, Object> scanUnderExistingLock(
            Map<String, Object> args, Consumer<Map<String, Object>> onProgress) throws IOException {
        Path root = Path.of((String) args.get("root")).toAbsolutePath().normalize();
        var payload = new LinkedHashMap<String, Object>(args);
        payload.remove("execution_config");
        payload.remove("_progress_consumer");
        payload.remove("root");
        payload.put("readonly", false);
        if (router == null) {
            return executeDataSideScan(root.toRealPath(), payload, 6, onProgress);
        }
        ExecutionConfig exec = args.get("execution_config") instanceof ExecutionConfig cfg ? cfg : null;
        return router.execute(
                exec,
                root,
                "catalog.scan",
                payload,
                Duration.ofMinutes(15),
                onProgress,
                this::executeDataSideScan);
    }

    /** Unified data-side handler for {@code catalog.scan}, reused verbatim locally and in {@code DataLocalWorker}. */
    public Map<String, Object> executeDataSideScan(
            Path root,
            Map<String, Object> payload,
            int ioConcurrency,
            Consumer<Map<String, Object>> onProgress) throws IOException {
        long startNanos = System.nanoTime();
        if (onProgress != null) {
            onProgress.accept(Map.of(
                    "phase", "scanning", "operation", "catalog.scan",
                    "done", 0, "total", 0, "bytes_read", 0L, "detail", "正在发现目录文件…"));
        }
        var effective = new LinkedHashMap<String, Object>(payload);
        effective.put("root", root.toString());
        effective.put("readonly", !Boolean.FALSE.equals(payload.get("readonly")));
        effective.remove("expected_root_id");
        effective.remove("execution_config");
        effective.remove("_progress_consumer");
        effective.put("_io_concurrency", Math.max(1, Math.min(8, ioConcurrency)));
        Map<String, Object> scanned = scanUnderLock(effective, onProgress);
        long elapsedMs = Math.max(1L, (System.nanoTime() - startNanos) / 1_000_000L);
        if (onProgress != null) {
            int pkgCount = scanned.get("packages") instanceof List<?> list ? list.size() : 0;
            onProgress.accept(Map.of(
                    "phase", "scanning", "operation", "catalog.scan",
                    "done", pkgCount, "total", pkgCount, "bytes_read", 0L,
                    "detail", "扫描完成（" + elapsedMs + " ms）"));
        }
        return scanned;
    }

    /** Executed inside the remote lightweight worker with bounded local disk concurrency. */
    public Map<String, Object> scanReadOnlyLocal(Map<String, Object> args, int ioConcurrency) throws IOException {
        Path root = Path.of((String) args.get("root")).toAbsolutePath().normalize();
        return executeDataSideScan(root, args, ioConcurrency, null);
    }

    @Override
    public Map<String, Object> scanUnderLock(Map<String, Object> args) throws IOException {
        return scanUnderLock(args, null);
    }

    private Map<String, Object> scanUnderLock(
            Map<String, Object> args, Consumer<Map<String, Object>> onProgress) throws IOException {
        Path root = Path.of((String) args.get("root")).toAbsolutePath().normalize();
        boolean readonly = Boolean.TRUE.equals(args.get("readonly")), deep = Boolean.TRUE.equals(args.get("deep"));
        int ioConcurrency = args.get("_io_concurrency") instanceof Number n ? Math.max(1, Math.min(8, n.intValue())) : 6;
        String path = (String) args.get("path");
        String scope = path == null ? (String) args.get("scope") : LocalCatalogFiles.scopeOf(path);
        boolean fileStat = Boolean.TRUE.equals(args.get("include_file_stat"));
        Object before = readonly ? LocalCatalogFiles.stamp(root) : null;
        var key = new ScanKey(root, before, fileStat);
        boolean share = readonly && !deep && path == null;
        boolean parallel = share && ioConcurrency > 1;
        Reads reads;
        synchronized (overlapping) {
            reads = share ? overlapping.computeIfAbsent(key, unused -> new Reads()) : new Reads();
            reads.users++;
        }
        try {
            var indexes = new ArrayList<String>();
            var packages = new ArrayList<String>();
            if (path == null) discover(root, scope, reads, indexes, packages, parallel);
            else packages.add(path);
            if (scope != null) indexes = new ArrayList<>(List.of(LocalCatalogFiles.indexPath(scope)));
            var issues = new ArrayList<Map<String, Object>>();
            var rows = new ArrayList<Map<String, Object>>();
            for (String name : indexes) {
                if (name.equals("index.json")) continue;
                var result = reads.indexes.get(name, id -> {
                    try { return new Result(files.rawIndex(root, id), null); }
                    catch (IOException | RuntimeException e) { return new Result(null, LocalCatalogFiles.issue(id, "dataset_descriptor", e)); }
                });
                if (result.issue() != null) issues.add(result.issue());
                else rows.add(result.value());
            }
            var datasets = files.label(root, rows, (String) args.get("primary"), args.containsKey("workspace"));
            var groups = new LinkedHashMap<String, List<String>>();
            for (String name : packages) {
                try {
                    String owner = CatalogManifest.scopeOfPackage(name);
                    groups.computeIfAbsent(owner, unused -> new ArrayList<>()).add(name);
                } catch (IllegalArgumentException invalid) {
                    issues.add(LocalCatalogFiles.issue(name, "package_descriptor", invalid));
                }
            }
            var changed = new HashSet<>((Collection<?>) args.getOrDefault("changed", List.of()));
            var inspected = new ArrayList<Map<String, Object>>();
            int totalPackages = 0;
            for (var dataset : datasets) {
                totalPackages += groups.getOrDefault((String) dataset.get("scope"), List.of()).size();
            }
            var inspectedCount = new AtomicInteger();
            var lastProgressAt = new long[1];
            var progressLock = new Object();
            for (var dataset : datasets) {
                String id = (String) dataset.get("scope");
                var descriptors = groups.getOrDefault(id, List.of());
                boolean minute = market.usesMinuteIndex(dataset);
                boolean checkPrefix = readonly && !deep && descriptors.size() >= 128;
                boolean absent = checkPrefix && PackageEvidenceInspector.missingDirectory(root, "data/" + id);
                var missingYears = new ConcurrentHashMap<String, Boolean>();
                final int totalFinal = totalPackages;
                Function<String, Result> inspect = name -> {
                    Result out = reads.packages.get(name, ignored -> {
                        try {
                            var descriptor = files.packageFile(root, name);
                            String year = descriptor.get("period").toString().substring(0, 4);
                            boolean missing = absent || checkPrefix && missingYears.computeIfAbsent(year,
                                    y -> PackageEvidenceInspector.missingDirectory(root, "data/" + id + "/" + y));
                            return new Result(evidence.inspectPackage(root, dataset, descriptor, deep || changed.contains(name),
                                    minute, readonly, fileStat, missing), null);
                        } catch (IOException | RuntimeException e) {
                            return new Result(null, LocalCatalogFiles.issue(name, "package_descriptor", e));
                        }
                    });
                    if (onProgress != null && totalFinal > 0) {
                        int count = inspectedCount.incrementAndGet();
                        long now = System.nanoTime();
                        boolean send;
                        synchronized (progressLock) {
                            send = count == 1 || count == totalFinal || now - lastProgressAt[0] >= 200_000_000L;
                            if (send) lastProgressAt[0] = now;
                        }
                        if (send) {
                            onProgress.accept(Map.of(
                                    "phase", "scanning", "operation", "catalog.scan",
                                    "done", count, "total", totalFinal, "bytes_read", 0L, "detail", name));
                        }
                    }
                    return out;
                };
                for (int offset = 0; offset < descriptors.size(); offset += BATCH) {
                    for (var result : ordered(descriptors.subList(offset, Math.min(offset + BATCH, descriptors.size())), inspect, parallel)) {
                        if (result.issue() != null) issues.add(result.issue());
                        else {
                            issues.addAll(CatalogPresentation.objects(result.value(), "issues"));
                            inspected.add(result.value());
                        }
                    }
                }
            }
            if (readonly && !Objects.equals(before, LocalCatalogFiles.stamp(root))) throw new IllegalArgumentException("磁力目录正在更新，请稍后刷新。");
            return Map.of("datasets", datasets, "packages", inspected, "issues", issues, "errors", issues);
        } finally {
            synchronized (overlapping) {
                if (--reads.users == 0) overlapping.remove(key, reads);
            }
        }
    }

    private <T,R> List<R> ordered(List<T> items, Function<T,R> read, boolean parallel) {
        if (!parallel || items.size() < 4) return items.stream().map(read).toList();
        var batch = items.stream().map(item -> CompletableFuture.supplyAsync(() -> read.apply(item), readers)).toList();
        return batch.stream().map(CompletableFuture::join).toList();
    }

    private void discover(Path root, String scope, Reads reads, List<String> indexes, List<String> packages,
                          boolean parallel) throws IOException {
        Path catalog = LocalFileEvidence.checked(root, "catalog");
        Path start = scope == null ? catalog : LocalFileEvidence.checked(catalog, CatalogManifest.validateScope(scope));
        List<Path> pending = List.of(start);
        while (!pending.isEmpty()) {
            var children = new ArrayList<Path>();
            for (int i = 0; i < pending.size(); i += BATCH) {
                var batch = pending.subList(i, Math.min(i + BATCH, pending.size()));
                for (var dir : ordered(batch, p -> reads.directories.get(p, path -> list(catalog, path)), parallel)) {
                    indexes.addAll(dir.indexes());
                    packages.addAll(dir.packages());
                    children.addAll(dir.children());
                }
            }
            pending = children;
        }
        indexes.sort(null);
        packages.sort(null);
    }

    Directory list(Path catalog, Path path) {
        var children = new ArrayList<Path>();
        var indexes = new ArrayList<String>();
        var packages = new ArrayList<String>();
        try (var stream = Files.newDirectoryStream(path)) {
            for (Path child : stream) {
                if (Files.isDirectory(child, LinkOption.NOFOLLOW_LINKS)) children.add(child);
                String name = child.getFileName().toString();
                if (name.equals("index.json") && (!Files.isSymbolicLink(child) || Files.exists(child)))
                    indexes.add(catalog.relativize(child).toString().replace(java.io.File.separatorChar, '/'));
                else if (name.endsWith(".parquet.json"))
                    packages.add(catalog.relativize(child).toString().replace(java.io.File.separatorChar, '/'));
            }
        } catch (AccessDeniedException | NoSuchFileException | NotDirectoryException ignored) {
            // Optional subtrees may be absent or inaccessible.
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
        return new Directory(children, indexes, packages);
    }

    @PreDestroy void close() { scanners.shutdownNow(); readers.shutdownNow(); }
}
