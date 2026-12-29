package org.freequantdb.modules.validation.service;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.execution.ExecutionConfig;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.infrastructure.metainfo.SinglePassTorrentHash;
import org.freequantdb.infrastructure.metainfo.TorrentValidation;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.service.CatalogPresentation;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.validation.api.ValidationInventoryLookup;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Verify one or a batch of catalog packages through the unified {@link ExecutionRouter}
 * ({@code package.verify_hashes}), running the exact same bounded-parallel single-pass
 * verification handler in both local mode and SSH data-local mode.
 */
@Service
public class CatalogPackageHash {
    private final LocalCatalogFiles catalog;
    private final ValidationInventoryLookup inventory;
    private final AsyncOperations jobs;
    private final ExecutionRouter router;
    private final FileIntegrityValidator validator;

    public CatalogPackageHash(
            LocalCatalogFiles catalog,
            ValidationInventoryLookup inventory,
            AsyncOperations jobs,
            ExecutionRouter router,
            FileIntegrityValidator validator) {
        this.catalog = catalog;
        this.inventory = inventory;
        this.jobs = jobs;
        this.router = router;
        this.validator = validator;
    }

    public CompletableFuture<Map<String, Object>> verifyHash(Map<String, Object> args) {
        return jobs.inspect(() -> {
            try {
                Path root = Path.of((String) args.get("root")).toRealPath();
                ExecutionConfig exec = args.get("execution_config") instanceof ExecutionConfig c ? c : null;
                return Map.of("value", verify(root, (String) args.get("path"), exec));
            } catch (IOException e) { throw new UncheckedIOException(e.getMessage(), e); }
        });
    }

    public CompletableFuture<Map<String, Object>> verifyBatch(
            Path root, List<String> descriptors, ExecutionConfig exec) {
        return jobs.inspect(() -> {
            try {
                return Map.of("value", verifyBatchSync(root.toRealPath(), descriptors, exec, null));
            } catch (IOException e) { throw new UncheckedIOException(e.getMessage(), e); }
        });
    }

    public Map<String, Object> verify(Path root, String descriptor) throws IOException {
        return verify(root, descriptor, null);
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> verify(Path root, String descriptor, ExecutionConfig exec) throws IOException {
        Map<String, Object> batch = verifyBatchSync(root, List.of(descriptor), exec, null);
        List<Map<String, Object>> rows = (List<Map<String, Object>>) batch.get("results");
        if (rows == null || rows.isEmpty()) throw new IllegalStateException("校验未返回结果。");
        var raw = rows.get(0);
        String status = Objects.toString(raw.get("status"), "error");
        if ("error".equals(status)) {
            String message = Objects.toString(raw.get("error"), "校验失败");
            if (message.contains("变化")) throw new IllegalArgumentException(message);
            throw new IllegalStateException(message);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("status", status);
        out.put("method", raw.get("method"));
        if ("missing".equals(status) || "unavailable".equals(status)) {
            return out;
        }
        if (raw.containsKey("expected")) out.put("expected", raw.get("expected"));
        if (raw.containsKey("actual")) out.put("actual", raw.get("actual"));
        out.put("execution_location", batch.get("execution_location"));
        return out;
    }

    /**
     * Resolve optional fallback SHA-256 values from local SQLite, then execute the entire batch
     * via the unified {@link ExecutionRouter} (local or one SSH session).
     */
    public Map<String, Object> verifyBatchSync(
            Path root, List<String> descriptors, ExecutionConfig exec, Consumer<Map<String, Object>> onProgress)
            throws IOException {
        ExecutionConfig effective = router != null ? router.resolveConfig(root, exec) : ExecutionConfig.local();
        var payload = new LinkedHashMap<String, Object>();
        payload.put("descriptors", descriptors);

        // Provide fallback sha256 map from local SQLite for descriptors that only declare magnet/info_hash.
        if (inventory != null) {
            Path database = LocalFileEvidence.checked(root, ".state/state/index.sqlite3");
            if (Files.isRegularFile(database)) {
                var allEntries = new LinkedHashMap<String, String>();
                if (!effective.isSsh()) {
                    var needLookup = new ArrayList<String>();
                    for (String descriptor : descriptors) {
                        var pkg = catalog.visiblePackage(root, descriptor);
                        if (pkg != null && pkg.get("sha256") == null
                                && pkg.get("info_hash") instanceof String id && !id.isBlank()) {
                            needLookup.add(id);
                        }
                    }
                    if (!needLookup.isEmpty()) {
                        var known = CatalogManifest.map(inventory.entriesByHash(database, needLookup));
                        for (String id : needLookup) {
                            Object sha = CatalogPresentation.object(known, id).get("sha256");
                            if (sha instanceof String s && !s.isBlank()) allEntries.put(id, s);
                        }
                    }
                }
                if (!allEntries.isEmpty()) payload.put("known_sha256", allEntries);
            }
        }

        Map<String, Object> result = router != null
                ? new LinkedHashMap<>(router.execute(
                        effective, root, "package.verify_hashes", payload, Duration.ofMinutes(30),
                        onProgress, this::executeDataSideVerify))
                : new LinkedHashMap<>(executeDataSideVerify(root.toRealPath(), payload, 1, onProgress));
        result.put("execution_location", effective.locationLabel());
        return result;
    }

    /**
     * Unified data-side handler for {@code package.verify_hashes}, reused verbatim locally and
     * inside {@code DataLocalWorker} with bounded {@code ioConcurrency} and pure-Java single-pass
     * verification. Never touches SQLite.
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> executeDataSideVerify(
            Path root,
            Map<String, Object> payload,
            int ioConcurrency,
            Consumer<Map<String, Object>> onProgress) throws IOException {
        Object generationBefore = LocalCatalogFiles.stamp(root);
        Map<String, Object> knownSha = payload.get("known_sha256") instanceof Map<?, ?> m
                ? (Map<String, Object>) m : Map.of();

        List<Map<String, Object>> items = new ArrayList<>();
        if (payload.get("items") instanceof List<?> rawItems && !rawItems.isEmpty()) {
            for (Object raw : rawItems) {
                if (raw instanceof Map<?, ?> m) items.add((Map<String, Object>) m);
            }
        } else if (payload.get("descriptors") instanceof List<?> rawDescriptors) {
            for (Object raw : rawDescriptors) {
                if (!(raw instanceof String descriptor) || descriptor.isBlank()) continue;
                var pkg = catalog.visiblePackage(root, descriptor);
                var item = new LinkedHashMap<String, Object>();
                item.put("descriptor", descriptor);
                item.put("_pkg", pkg);
                if (pkg != null) {
                    String identity = pkg.get("info_hash") instanceof String s ? s : null;
                    String expected = pkg.get("sha256") instanceof String s ? s
                            : (identity != null && knownSha.get(identity) instanceof String ks ? ks : null);
                    item.put("file", pkg.get("file"));
                    item.put("info_hash", identity);
                    item.put("sha256", expected);
                    item.put("size_bytes", pkg.get("size_bytes"));
                }
                items.add(item);
            }
        }

        long startNanos = System.nanoTime();
        var totalBytes = new AtomicLong();
        var doneCount = new AtomicInteger();
        int total = items.size();

        List<Map<String, Object>> results = FileIntegrityValidator.runBounded(items, ioConcurrency, item -> {
            String descriptor = String.valueOf(item.getOrDefault("descriptor", ""));
            String relativeFile = item.get("file") instanceof String s ? s : null;
            String expectedSha = item.get("sha256") instanceof String s && !s.isBlank() ? s : null;
            String identity = item.get("info_hash") instanceof String s && !s.isBlank() ? s : null;
            Long expectedSize = item.get("size_bytes") instanceof Number n ? n.longValue() : null;
            var row = new LinkedHashMap<String, Object>();
            row.put("descriptor", descriptor);
            try {
                if (relativeFile == null || relativeFile.isBlank()) {
                    row.put("status", "missing");
                    row.put("method", null);
                } else {
                    Path file = LocalFileEvidence.readable(root, relativeFile);
                    var before = LocalFileEvidence.stamp(file);
                    if (before == null) {
                        row.put("status", "missing");
                        row.put("method", null);
                    } else if (expectedSha != null) {
                        var digested = FileOperations.digestWithStamp(file);
                        long bytes = totalBytes.addAndGet(digested.bytesRead());
                        if (!before.equals(digested.stamp()) || !before.equals(LocalFileEvidence.stamp(file))) {
                            throw new IllegalArgumentException("文件或磁力目录在校验期间发生了变化，请重新校验。");
                        }
                        if (item.get("_pkg") instanceof Map<?, ?> origPkg
                                && (!Objects.equals(origPkg, catalog.visiblePackage(root, descriptor))
                                    || !before.equals(LocalFileEvidence.stamp(LocalFileEvidence.readable(root, relativeFile))))) {
                            throw new IllegalArgumentException("文件或磁力目录在校验期间发生了变化，请重新校验。");
                        }
                        String actual = HexFormat.of().formatHex(digested.digest());
                        row.put("method", "sha256");
                        row.put("expected", expectedSha);
                        row.put("actual", actual);
                        row.put("status", expectedSha.equals(actual) ? "verified" : "mismatch");
                        row.put("bytes_read", digested.bytesRead());
                        row.put("stamp", before);
                        emitProgress(onProgress, doneCount.incrementAndGet(), total, bytes, descriptor);
                        return row;
                    } else if (identity != null) {
                        String name = file.getFileName().toString();
                        Path metaPath = LocalFileEvidence.checked(
                                root, ".state/history/" + identity + "/" + name + ".btmeta");
                        if (!Files.isRegularFile(metaPath, LinkOption.NOFOLLOW_LINKS)) {
                            row.put("status", "unavailable");
                            row.put("method", null);
                        } else {
                            byte[] metadata = TorrentValidation.readMetadata(metaPath);
                            SinglePassTorrentHash.VerifyResult verified;
                            try {
                                verified = SinglePassTorrentHash.verifyAgainstMeta(
                                        file, metadata, identity, name, expectedSize, false);
                            } catch (IllegalArgumentException invalidMeta) {
                                row.put("status", "unavailable");
                                row.put("method", null);
                                emitProgress(onProgress, doneCount.incrementAndGet(), total, totalBytes.get(), descriptor);
                                return row;
                            }
                            var after = LocalFileEvidence.stamp(file);
                            if (verified.changedDuringRead() || !before.equals(after)) {
                                throw new IllegalArgumentException("文件或磁力目录在校验期间发生了变化，请重新校验。");
                            }
                            if (item.get("_pkg") instanceof Map<?, ?> origPkg
                                    && (!Objects.equals(origPkg, catalog.visiblePackage(root, descriptor))
                                        || !before.equals(LocalFileEvidence.stamp(LocalFileEvidence.readable(root, relativeFile))))) {
                                throw new IllegalArgumentException("文件或磁力目录在校验期间发生了变化，请重新校验。");
                            }
                            long bytes = totalBytes.addAndGet(verified.bytesRead());
                            row.put("method", "bt_pieces");
                            row.put("status", verified.piecesValid() ? "verified" : "mismatch");
                            row.put("bytes_read", verified.bytesRead());
                            row.put("stamp", before);
                            emitProgress(onProgress, doneCount.incrementAndGet(), total, bytes, descriptor);
                            return row;
                        }
                    } else {
                        row.put("status", "unavailable");
                        row.put("method", null);
                    }
                }
            } catch (NoSuchFileException missing) {
                row.put("status", "missing");
                row.put("method", null);
            } catch (IOException | RuntimeException error) {
                row.put("status", "error");
                row.put("error", Objects.toString(error.getMessage(), "Verification failed"));
            }
            emitProgress(onProgress, doneCount.incrementAndGet(), total, totalBytes.get(), descriptor);
            return row;
        });

        Object generationAfter = LocalCatalogFiles.stamp(root);
        if (!Objects.equals(generationBefore, generationAfter)) {
            throw new IllegalArgumentException("文件或磁力目录在校验期间发生了变化，请重新校验。");
        }
        long elapsedMs = Math.max(1L, (System.nanoTime() - startNanos) / 1_000_000L);
        long bytes = totalBytes.get();
        return Map.of(
                "results", results,
                "bytes_read", bytes,
                "elapsed_ms", elapsedMs,
                "throughput_bps", (bytes * 1000L) / elapsedMs);
    }

    private static void emitProgress(
            Consumer<Map<String, Object>> onProgress, int done, int total, long bytes, String detail) {
        if (onProgress == null) return;
        var frame = new LinkedHashMap<String, Object>();
        frame.put("operation", "package.verify_hashes");
        frame.put("done", done);
        frame.put("total", total);
        frame.put("bytes_read", bytes);
        frame.put("detail", detail);
        onProgress.accept(frame);
    }
}
