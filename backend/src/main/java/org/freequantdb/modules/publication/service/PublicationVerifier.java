package org.freequantdb.modules.publication.service;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.freequantdb.infrastructure.execution.ExecutionConfig;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.infrastructure.metainfo.SinglePassTorrentHash;
import org.freequantdb.infrastructure.metainfo.TorrentValidation;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.modules.storage.api.InventoryReadApi;
import org.freequantdb.modules.storage.service.SnapshotFiles;
import org.freequantdb.modules.validation.service.FileIntegrityValidator;
import org.springframework.stereotype.Service;

/**
 * Resolve published identities from SQLite inventory and verify piece integrity via the unified
 * {@link ExecutionRouter} ({@code publication.verify_batch}), running the exact same bounded-parallel
 * pure-Java verifier locally or on the remote data host.
 */
@Service
public final class PublicationVerifier {
    private final InventoryReadApi inventory;
    private final ExecutionRouter router;
    private final FileIntegrityValidator validator;

    public PublicationVerifier(
            InventoryReadApi inventory,
            ExecutionRouter router,
            FileIntegrityValidator validator) {
        this.inventory = inventory;
        this.router = router;
        this.validator = validator;
    }

    public List<Map<String, Object>> verify(WorkerRoot root, String database, List<String> ids) throws IOException {
        return verify(root, database, ids, null, null);
    }

    public List<Map<String, Object>> verify(
            WorkerRoot root, String database, List<String> ids, ExecutionConfig exec) throws IOException {
        return verify(root, database, ids, exec, null);
    }

    @SuppressWarnings("unchecked")
    public List<Map<String, Object>> verify(
            WorkerRoot root,
            String database,
            List<String> ids,
            ExecutionConfig exec,
            Consumer<Map<String, Object>> onProgress) throws IOException {
        var entries = (Map<String, Map<String, Object>>) inventory.inventoryByHash(
                Map.of("path", database, "ids", ids));
        Path localRoot = root.checked();
        var items = new ArrayList<Map<String, Object>>(ids.size());
        var ordered = new ArrayList<Map<String, Object>>(ids.size());
        for (String id : ids) {
            var entry = entries.get(id);
            if (entry == null) throw new IllegalArgumentException("Unknown publication identity");
            ordered.add(entry);
            var item = new LinkedHashMap<String, Object>();
            item.put("id", id);
            item.put("file", SnapshotFiles.relativeImmutable(entry));
            item.put("metadata_file", SnapshotFiles.relativeMetadata(entry));
            item.put("size", entry.get("size"));
            items.add(item);
        }
        var payload = new LinkedHashMap<String, Object>();
        payload.put("items", items);
        var result = router.execute(
                exec,
                localRoot,
                "publication.verify_batch",
                payload,
                Duration.ofMinutes(30),
                onProgress,
                this::executeDataSideVerify);
        var rows = (List<Map<String, Object>>) result.get("results");
        if (rows == null || rows.size() != ids.size()) {
            throw new IllegalStateException("校验返回结果数量不匹配。");
        }
        for (int i = 0; i < rows.size(); i++) {
            if (!Boolean.TRUE.equals(rows.get(i).get("valid"))) {
                throw new IllegalStateException("Published file failed piece verification: " + ids.get(i)
                        + (rows.get(i).get("error") != null ? " (" + rows.get(i).get("error") + ")" : ""));
            }
        }
        return ordered;
    }

    /**
     * Unified data-side handler for {@code publication.verify_batch}, reused verbatim locally and
     * inside {@code DataLocalWorker} with bounded {@code ioConcurrency} and pure-Java BT v1 piece
     * verification. Never touches SQLite.
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> executeDataSideVerify(
            Path root,
            Map<String, Object> payload,
            int ioConcurrency,
            Consumer<Map<String, Object>> onProgress) {
        List<Map<String, Object>> items = payload.get("items") instanceof List<?> raw
                ? (List<Map<String, Object>>) raw : List.of();
        long startNanos = System.nanoTime();
        var totalBytes = new AtomicLong();
        var doneCount = new AtomicInteger();
        int total = items.size();

        List<Map<String, Object>> results = FileIntegrityValidator.runBounded(items, ioConcurrency, item -> {
            String id = String.valueOf(item.getOrDefault("id", ""));
            String relFile = String.valueOf(item.getOrDefault("file", ""));
            String relMeta = String.valueOf(item.getOrDefault("metadata_file", ""));
            Long expectedSize = item.get("size") instanceof Number n ? n.longValue() : null;
            var row = new LinkedHashMap<String, Object>();
            row.put("id", id);
            try {
                Path file = LocalFileEvidence.readable(root, relFile);
                Path torrent = LocalFileEvidence.checked(root, relMeta);
                var before = LocalFileEvidence.stamp(file);
                if (before == null) throw new NoSuchFileException(relFile);
                byte[] metaBytes = TorrentValidation.readMetadata(torrent);
                var verified = SinglePassTorrentHash.verifyAgainstMeta(
                        file, metaBytes, id, file.getFileName().toString(), expectedSize, false);
                var after = LocalFileEvidence.stamp(file);
                if (verified.changedDuringRead() || !before.equals(after)) {
                    throw new IllegalStateException("文件在校验期间发生变化：" + id);
                }
                long bytes = totalBytes.addAndGet(verified.bytesRead());
                row.put("valid", verified.piecesValid());
                row.put("status", verified.piecesValid() ? "verified" : "mismatch");
                row.put("bytes_read", verified.bytesRead());
                emitProgress(onProgress, doneCount.incrementAndGet(), total, bytes, id);
            } catch (Exception error) {
                row.put("valid", false);
                row.put("status", "error");
                row.put("error", Objects.toString(error.getMessage(), error.getClass().getSimpleName()));
                emitProgress(onProgress, doneCount.incrementAndGet(), total, totalBytes.get(), id);
            }
            return row;
        });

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
        frame.put("operation", "publication.verify_batch");
        frame.put("done", done);
        frame.put("total", total);
        frame.put("bytes_read", bytes);
        frame.put("detail", detail);
        onProgress.accept(frame);
    }
}
