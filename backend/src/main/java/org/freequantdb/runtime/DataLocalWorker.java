package org.freequantdb.runtime;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.infrastructure.metainfo.TorrentJobs;
import org.freequantdb.infrastructure.metainfo.TorrentValidation;
import org.freequantdb.infrastructure.parquet.ParquetConcatenator;
import org.freequantdb.infrastructure.sqlite.MountedStorage;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.storage.service.LocalCatalogScan;
import org.springframework.stereotype.Service;

/**
 * Lightweight data-side worker entrypoint invoked via {@code java -jar fqdb-core.jar worker run}.
 * Never starts Tomcat, BT seeding sessions, schedulers, or writes SQLite.
 * Reuses existing scanning, Parquet, SHA-256, and jlibtorrent implementations verbatim.
 */
@Service
public final class DataLocalWorker {
    private static final TypeReference<Map<String, Object>> OBJECT = new TypeReference<>() {};
    private final ObjectMapper mapper;
    private final ExecutionRouter router;
    private final LocalCatalogScan catalogScan;
    private final LocalCatalogFiles catalogFiles;

    public DataLocalWorker(
            ObjectMapper mapper,
            ExecutionRouter router,
            LocalCatalogScan catalogScan,
            LocalCatalogFiles catalogFiles) {
        this.mapper = mapper;
        this.router = router;
        this.catalogScan = catalogScan;
        this.catalogFiles = catalogFiles;
    }

    public void run(String[] args, BufferedReader input, PrintStream output) throws IOException {
        String sub = args.length >= 2 ? args[1] : "run";
        if (!"run".equals(sub) && !"probe".equals(sub)) {
            emit(output, errorFrame("invalid_args", "Usage: fqdb worker [run|probe]"));
            return;
        }
        String line = input.readLine();
        if (line == null || line.isBlank()) {
            emit(output, errorFrame("empty_request", "Missing worker JSON request on stdin"));
            return;
        }
        Map<String, Object> req;
        try {
            req = mapper.readValue(line, OBJECT);
        } catch (IOException malformed) {
            emit(output, errorFrame("invalid_json", "Malformed worker JSON request: " + malformed.getMessage()));
            return;
        }
        String operation = req.get("operation") instanceof String s ? s : "";
        String rootStr = req.get("root") instanceof String s ? s : "";
        String expectedVersion = req.get("expected_version") instanceof String s ? s : null;
        int ioConcurrency = req.get("io_concurrency") instanceof Number n ? Math.max(1, Math.min(8, n.intValue())) : 1;
        @SuppressWarnings("unchecked")
        Map<String, Object> payload = req.get("payload") instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();

        try {
            String workerVersion = router.currentVersion();
            if (!"probe".equals(operation) && expectedVersion != null && !expectedVersion.isBlank()
                    && !expectedVersion.equals(workerVersion)) {
                emit(output, errorFrame("version_mismatch",
                        "Worker 版本不一致（远程 v" + workerVersion + "，本地 v" + expectedVersion + "），请先更新 Worker。"));
                return;
            }
            if (rootStr.isBlank()) {
                emit(output, errorFrame("config_missing", "Missing remote data root"));
                return;
            }
            Path root = Path.of(rootStr).toAbsolutePath().normalize();
            if (!Files.isDirectory(root)) {
                emit(output, errorFrame("root_missing", "远程数据目录不存在：" + root));
                return;
            }
            root = root.toRealPath();
            Map<String, Object> result = switch (operation) {
                case "probe" -> handleProbe(root, payload, workerVersion);
                case "catalog.scan" -> handleCatalogScan(root, payload, ioConcurrency, output);
                case "package.verify_hashes" -> handleVerifyHashes(root, payload, output);
                case "torrent.create_batch" -> handleCreateTorrents(root, payload, output);
                case "publication.verify_batch" -> handleVerifyPublications(root, payload, output);
                case "file.digest_batch" -> handleDigestBatch(root, payload, output);
                case "storage.concatenate" -> handleConcatenate(root, payload, output);
                default -> throw new IllegalArgumentException("Unsupported worker operation: " + operation);
            };
            emit(output, Map.of("type", "result", "data", result));
        } catch (IllegalArgumentException bad) {
            emit(output, errorFrame("bad_request", Objects.toString(bad.getMessage(), "Invalid worker request")));
        } catch (Exception error) {
            emit(output, errorFrame("worker_error", Objects.toString(error.getMessage(), error.getClass().getSimpleName())));
        }
    }

    private Map<String, Object> handleProbe(Path root, Map<String, Object> payload, String workerVersion) {
        String localId = payload.get("expected_root_id") instanceof String s ? s.strip() : "";
        String remoteId = ExecutionRouter.readRootId(root);
        var out = new LinkedHashMap<String, Object>();
        out.put("worker_version", workerVersion);
        out.put("java_version", System.getProperty("java.version"));
        out.put("os", System.getProperty("os.name"));
        out.put("arch", System.getProperty("os.arch"));
        out.put("root", root.toString());
        out.put("root_id", remoteId);
        out.put("root_id_matches", !localId.isEmpty() && localId.equals(remoteId));
        out.put("mount", MountedStorage.inspect(root).toMap());
        out.put("has_catalog", Files.isDirectory(root.resolve("catalog")));
        out.put("has_data", Files.isDirectory(root.resolve("data")));
        return out;
    }

    private Map<String, Object> handleCatalogScan(
            Path root, Map<String, Object> payload, int ioConcurrency, PrintStream output) throws IOException {
        String expectedRootId = payload.get("expected_root_id") instanceof String s ? s.strip() : "";
        verifyRootId(root, expectedRootId);
        long startNanos = System.nanoTime();
        emitProgress(output, "catalog.scan", 0, 1, 0, "正在远程扫描目录与缓存…");
        var scanArgs = new LinkedHashMap<String, Object>(payload);
        scanArgs.put("root", root.toString());
        scanArgs.put("readonly", true);
        scanArgs.remove("expected_root_id");
        scanArgs.remove("execution_config");
        Map<String, Object> scanned = new LinkedHashMap<>(catalogScan.scanReadOnlyLocal(scanArgs, ioConcurrency));
        long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
        scanned.put("execution_location", "remote_worker");
        scanned.put("elapsed_ms", elapsedMs);
        scanned.put("io_concurrency", ioConcurrency);
        emitProgress(output, "catalog.scan", 1, 1, 0, "远程扫描完成（" + elapsedMs + " ms）");
        return scanned;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> handleVerifyHashes(Path root, Map<String, Object> payload, PrintStream output) throws IOException {
        verifyRootId(root, payload.get("expected_root_id") instanceof String s ? s.strip() : "");
        List<Map<String, Object>> items = payload.get("items") instanceof List<?> raw
                ? (List<Map<String, Object>>) raw : List.of();
        Object generationBefore = LocalCatalogFiles.stamp(root);
        var results = new ArrayList<Map<String, Object>>(items.size());
        long totalBytes = 0;
        long startNanos = System.nanoTime();
        for (int i = 0; i < items.size(); i++) {
            Map<String, Object> item = items.get(i);
            String descriptor = String.valueOf(item.getOrDefault("descriptor", ""));
            String relativeFile = item.get("file") instanceof String s ? s : null;
            String expectedSha = item.get("sha256") instanceof String s && !s.isBlank() ? s : null;
            String identity = item.get("info_hash") instanceof String s && !s.isBlank() ? s : null;
            Object sizeObj = item.get("size_bytes");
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
                        totalBytes += digested.bytesRead();
                        String actual = HexFormat.of().formatHex(digested.digest());
                        row.put("method", "sha256");
                        row.put("expected", expectedSha);
                        row.put("actual", actual);
                        row.put("status", expectedSha.equals(actual) ? "verified" : "mismatch");
                        row.put("bytes_read", digested.bytesRead());
                        row.put("stamp", before);
                    } else if (identity != null) {
                        String name = file.getFileName().toString();
                        Path metaPath = LocalFileEvidence.checked(root, ".state/history/" + identity + "/" + name + ".btmeta");
                        byte[] metadata = TorrentValidation.readMetadata(metaPath);
                        TorrentValidation.checkedMetadata(metadata, identity, name, sizeObj, false);
                        boolean valid = TorrentJobs.verify(file, metadata);
                        var after = LocalFileEvidence.stamp(file);
                        if (!before.equals(after)) {
                            throw new IllegalStateException("文件在校验期间发生变化，请重新校验。");
                        }
                        totalBytes += before.get(2).longValue();
                        row.put("method", "bt_pieces");
                        row.put("status", valid ? "verified" : "mismatch");
                        row.put("bytes_read", before.get(2).longValue());
                        row.put("stamp", before);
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
            results.add(row);
            emitProgress(output, "package.verify_hashes", i + 1, items.size(), totalBytes, descriptor);
        }
        Object generationAfter = LocalCatalogFiles.stamp(root);
        if (!Objects.equals(generationBefore, generationAfter)) {
            throw new IllegalStateException("磁力目录在校验期间发生变化，请重新校验。");
        }
        long elapsedMs = Math.max(1L, (System.nanoTime() - startNanos) / 1_000_000L);
        return Map.of(
                "results", results,
                "bytes_read", totalBytes,
                "elapsed_ms", elapsedMs,
                "throughput_bps", (totalBytes * 1000L) / elapsedMs);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> handleCreateTorrents(Path root, Map<String, Object> payload, PrintStream output) {
        verifyRootId(root, payload.get("expected_root_id") instanceof String s ? s.strip() : "");
        List<Map<String, Object>> items = payload.get("items") instanceof List<?> raw
                ? (List<Map<String, Object>>) raw : List.of();
        var results = new ArrayList<Map<String, Object>>(items.size());
        long totalBytes = 0;
        long startNanos = System.nanoTime();
        for (int i = 0; i < items.size(); i++) {
            Map<String, Object> item = items.get(i);
            String relPath = String.valueOf(item.getOrDefault("path", ""));
            int pieceSize = item.get("piece_size") instanceof Number n ? n.intValue() : 262_144;
            String creator = item.get("creator") instanceof String s ? s : "FreeQuantDB";
            boolean includeSha256 = Boolean.TRUE.equals(item.get("include_sha256"));
            var row = new LinkedHashMap<String, Object>();
            row.put("path", relPath);
            try {
                Path file = LocalFileEvidence.readable(root, relPath);
                var before = LocalFileEvidence.stamp(file);
                if (before == null) throw new NoSuchFileException(relPath);
                String sha256 = includeSha256 ? HexFormat.of().formatHex(FileOperations.digestWithStamp(file).digest()) : null;
                var torrent = TorrentJobs.create(file, pieceSize, creator);
                var after = LocalFileEvidence.stamp(file);
                if (!before.equals(after)) {
                    throw new IllegalStateException("文件在生成磁力期间发生变化：" + relPath);
                }
                long size = before.get(2).longValue();
                totalBytes += includeSha256 ? size * 2 : size;
                row.put("status", "ok");
                row.put("identity", torrent.identity());
                row.put("metadata", Base64.getEncoder().encodeToString(torrent.bytes()));
                row.put("size", size);
                row.put("stamp", before);
                if (sha256 != null) row.put("sha256", sha256);
            } catch (Exception error) {
                row.put("status", "error");
                row.put("error", Objects.toString(error.getMessage(), error.getClass().getSimpleName()));
            }
            results.add(row);
            emitProgress(output, "torrent.create_batch", i + 1, items.size(), totalBytes, relPath);
        }
        long elapsedMs = Math.max(1L, (System.nanoTime() - startNanos) / 1_000_000L);
        return Map.of(
                "results", results,
                "bytes_read", totalBytes,
                "elapsed_ms", elapsedMs,
                "throughput_bps", (totalBytes * 1000L) / elapsedMs);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> handleVerifyPublications(Path root, Map<String, Object> payload, PrintStream output) {
        verifyRootId(root, payload.get("expected_root_id") instanceof String s ? s.strip() : "");
        List<Map<String, Object>> items = payload.get("items") instanceof List<?> raw
                ? (List<Map<String, Object>>) raw : List.of();
        var results = new ArrayList<Map<String, Object>>(items.size());
        long totalBytes = 0;
        long startNanos = System.nanoTime();
        for (int i = 0; i < items.size(); i++) {
            Map<String, Object> item = items.get(i);
            String id = String.valueOf(item.getOrDefault("id", ""));
            String relFile = String.valueOf(item.getOrDefault("file", ""));
            String relMeta = String.valueOf(item.getOrDefault("metadata_file", ""));
            Object sizeObj = item.get("size");
            var row = new LinkedHashMap<String, Object>();
            row.put("id", id);
            try {
                Path file = LocalFileEvidence.readable(root, relFile);
                Path torrent = LocalFileEvidence.checked(root, relMeta);
                var before = LocalFileEvidence.stamp(file);
                if (before == null) throw new NoSuchFileException(relFile);
                byte[] metaBytes = TorrentValidation.readMetadata(torrent);
                TorrentValidation.checkedMetadata(metaBytes, id, file.getFileName().toString(), sizeObj, false);
                boolean valid = TorrentJobs.verify(file, metaBytes);
                var after = LocalFileEvidence.stamp(file);
                if (!before.equals(after)) {
                    throw new IllegalStateException("文件在校验期间发生变化：" + id);
                }
                totalBytes += before.get(2).longValue();
                row.put("valid", valid);
                row.put("status", valid ? "verified" : "mismatch");
                row.put("bytes_read", before.get(2).longValue());
            } catch (Exception error) {
                row.put("valid", false);
                row.put("status", "error");
                row.put("error", Objects.toString(error.getMessage(), error.getClass().getSimpleName()));
            }
            results.add(row);
            emitProgress(output, "publication.verify_batch", i + 1, items.size(), totalBytes, id);
        }
        long elapsedMs = Math.max(1L, (System.nanoTime() - startNanos) / 1_000_000L);
        return Map.of(
                "results", results,
                "bytes_read", totalBytes,
                "elapsed_ms", elapsedMs,
                "throughput_bps", (totalBytes * 1000L) / elapsedMs);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> handleDigestBatch(Path root, Map<String, Object> payload, PrintStream output) {
        verifyRootId(root, payload.get("expected_root_id") instanceof String s ? s.strip() : "");
        List<String> paths = payload.get("paths") instanceof List<?> raw
                ? (List<String>) raw : List.of();
        var results = new ArrayList<Map<String, Object>>(paths.size());
        long totalBytes = 0;
        long startNanos = System.nanoTime();
        for (int i = 0; i < paths.size(); i++) {
            String rel = paths.get(i);
            var row = new LinkedHashMap<String, Object>();
            row.put("path", rel);
            try {
                Path file = LocalFileEvidence.readable(root, rel);
                var digested = FileOperations.digestWithStamp(file);
                totalBytes += digested.bytesRead();
                row.put("status", "ok");
                row.put("sha256", HexFormat.of().formatHex(digested.digest()));
                row.put("bytes_read", digested.bytesRead());
                row.put("stamp", digested.stamp());
            } catch (Exception error) {
                row.put("status", "error");
                row.put("error", Objects.toString(error.getMessage(), error.getClass().getSimpleName()));
            }
            results.add(row);
            emitProgress(output, "file.digest_batch", i + 1, paths.size(), totalBytes, rel);
        }
        long elapsedMs = Math.max(1L, (System.nanoTime() - startNanos) / 1_000_000L);
        return Map.of(
                "results", results,
                "bytes_read", totalBytes,
                "elapsed_ms", elapsedMs,
                "throughput_bps", (totalBytes * 1000L) / elapsedMs);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> handleConcatenate(Path root, Map<String, Object> payload, PrintStream output)
            throws IOException {
        verifyRootId(root, payload.get("expected_root_id") instanceof String s ? s.strip() : "");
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
        emitProgress(output, "storage.concatenate", 0, inputs.size(), 0, relOutput);
        var result = ParquetConcatenator.concatenate(inputs, target);
        long elapsedMs = Math.max(1L, (System.nanoTime() - startNanos) / 1_000_000L);
        emitProgress(output, "storage.concatenate", inputs.size(), inputs.size(), result.sizeBytes(), relOutput);
        return Map.of(
                "rows", result.rows(),
                "row_groups", result.rowGroups(),
                "size_bytes", result.sizeBytes(),
                "sha256", result.sha256(),
                "elapsed_ms", elapsedMs);
    }

    private static void verifyRootId(Path root, String expectedRootId) {
        if (expectedRootId == null || expectedRootId.isBlank()) return;
        String actual = ExecutionRouter.readRootId(root);
        if (!expectedRootId.equals(actual)) {
            throw new IllegalArgumentException(
                    "远程数据根身份不一致（期望 " + expectedRootId + "，实际 " + actual + "）。请检查 remote_root 配置。");
        }
    }

    private void emitProgress(PrintStream output, String operation, int done, int total, long bytes, String detail) {
        var data = new LinkedHashMap<String, Object>();
        data.put("operation", operation);
        data.put("done", done);
        data.put("total", total);
        data.put("bytes_read", bytes);
        data.put("detail", detail);
        emit(output, Map.of("type", "progress", "data", data));
    }

    private static Map<String, Object> errorFrame(String code, String message) {
        return Map.of("type", "error", "code", code, "message", message);
    }

    private void emit(PrintStream output, Map<String, Object> frame) {
        try {
            byte[] bytes = mapper.writeValueAsBytes(frame);
            synchronized (output) {
                output.write(bytes);
                output.write('\n');
                output.flush();
            }
        } catch (IOException error) {
            throw new IllegalStateException("Failed to write worker frame", error);
        }
    }
}
