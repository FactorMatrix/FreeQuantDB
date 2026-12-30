package org.freequantdb.modules.validation.service;

import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.infrastructure.metainfo.SinglePassTorrentHash;
import org.freequantdb.infrastructure.metainfo.TorrentValidation;
import org.freequantdb.modules.validation.model.ValidationModels.FileVerificationRequest;
import org.freequantdb.modules.validation.model.ValidationModels.FileVerificationResult;
import org.freequantdb.modules.validation.model.ValidationModels.VerificationLevel;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Single authoritative file integrity verifier for FreeQuantDB.
 *
 * <p>Uses pure-Java single-pass hashing ({@link SinglePassTorrentHash}) so SHA-256 and
 * BitTorrent v1 piece SHA-1 / {@code .btmeta} verification read every file at most ONCE, with
 * atomic {@code .btmeta} materialization, TOCTOU file-change detection, concurrent in-flight
 * deduplication, and zero platform-specific JNI dependencies.
 */
@Service
public class FileIntegrityValidator {
    private static final int DEFAULT_PIECE_SIZE = SinglePassTorrentHash.DEFAULT_PIECE_SIZE;

    private final ConcurrentHashMap<String, CompletableFuture<FileVerificationResult>> inFlight =
            new ConcurrentHashMap<>();
    private final AtomicLong fullVerifications = new AtomicLong();

    public long fullVerificationCount() {
        return fullVerifications.get();
    }

    /**
     * Verify a local file according to {@link FileVerificationRequest#level()}, coalescing
     * concurrent requests targeting the same file, expected identity, and verification level.
     */
    public FileVerificationResult verify(FileVerificationRequest request) throws IOException {
        Path realRoot = request.root().toRealPath();
        Path data = request.dataFile();
        String key = realRoot + "|" + data.toAbsolutePath().normalize()
                + "|" + request.expectedInfoHash()
                + "|" + request.expectedSha256()
                + "|" + request.level()
                + "|" + request.createMissingBtMeta();
        var mine = new CompletableFuture<FileVerificationResult>();
        var existing = inFlight.putIfAbsent(key, mine);
        if (existing != null) {
            try {
                return existing.join();
            } catch (CompletionException error) {
                if (error.getCause() instanceof IOException io) throw io;
                if (error.getCause() instanceof RuntimeException rt) throw rt;
                throw new IOException("Concurrent file verification failed", error.getCause());
            }
        }
        try {
            FileVerificationResult result = verifyOnce(realRoot, request, false);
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

    private static boolean ctimeOnlyChange(List<Number> before, List<Number> after) {
        return before != null && after != null && before.size() >= 4 && after.size() >= 4
                && before.subList(0, 4).equals(after.subList(0, 4))
                && !before.equals(after);
    }

    private FileVerificationResult verifyOnce(Path realRoot, FileVerificationRequest request, boolean retried)
            throws IOException {
        Path data = request.dataFile();
        List<Number> before = LocalFileEvidence.stamp(data);
        if (before == null) {
            return FileVerificationResult.fail(
                    "local_missing", "Local file is missing: " + data.getFileName(), null, null, null, null);
        }
        long actualSize = before.get(2).longValue();
        Long expectedSize = request.expectedSize();
        if (expectedSize != null && expectedSize > 0 && actualSize != expectedSize) {
            return FileVerificationResult.fail(
                    "size_mismatch",
                    "Expected " + expectedSize + " bytes for " + data.getFileName() + ", observed " + actualSize,
                    "size", null, null, before);
        }
        if (request.level() == VerificationLevel.STAT_ONLY) {
            return FileVerificationResult.ok("stat", null, request.expectedInfoHash(), before, false);
        }

        String expectedSha256 = request.expectedSha256() == null || request.expectedSha256().isBlank()
                ? null
                : request.expectedSha256().toLowerCase(Locale.ROOT);
        boolean checkSha = expectedSha256 != null
                && (request.level() == VerificationLevel.SHA256 || request.level() == VerificationLevel.FULL);
        boolean checkBt = request.hasMagnet()
                && request.expectedInfoHash() != null && !request.expectedInfoHash().isBlank()
                && (request.level() == VerificationLevel.BT_PIECES || request.level() == VerificationLevel.FULL);

        if (!checkSha && !checkBt) {
            return FileVerificationResult.fail(
                    "no_verification_digest",
                    "No expected SHA-256 or BitTorrent identity provided for " + data.getFileName(),
                    null, null, null, before);
        }

        fullVerifications.incrementAndGet();

        // SHA-256 only (no BT check needed).
        if (checkSha && !checkBt) {
            FileOperations.DigestedFile digested;
            try {
                digested = FileOperations.digestWithStamp(data);
            } catch (IOException changedOrUnreadable) {
                return FileVerificationResult.fail(
                        "file_changed_during_check", changedOrUnreadable.getMessage(), "sha256", null, null, before);
            }
            List<Number> afterSha = LocalFileEvidence.stamp(data);
            if (!before.equals(digested.stamp()) || !before.equals(afterSha)) {
                if (!retried && (ctimeOnlyChange(before, digested.stamp()) || ctimeOnlyChange(before, afterSha))) {
                    return verifyOnce(realRoot, request, true);
                }
                return FileVerificationResult.fail(
                        "file_changed_during_check",
                        "File changed while computing SHA-256: " + data.getFileName(),
                        "sha256", null, null, before);
            }
            String actualSha256 = HexFormat.of().formatHex(digested.digest());
            if (!expectedSha256.equals(actualSha256)) {
                return FileVerificationResult.fail(
                        "sha256_mismatch",
                        "SHA-256 mismatch for " + data.getFileName()
                                + ": expected " + expectedSha256 + ", got " + actualSha256,
                        "sha256", actualSha256, null, before);
            }
            return FileVerificationResult.ok("sha256", actualSha256, request.expectedInfoHash(), before, false);
        }

        // Single-pass BT v1 (+ optional SHA-256 in the exact same sequential read!).
        String expectedId = request.expectedInfoHash();
        String fileName = data.getFileName().toString();
        Path metaPath = LocalFileEvidence.checked(
                realRoot, ".state/history/" + expectedId + "/" + fileName + ".btmeta");
        boolean metaExists = Files.isRegularFile(metaPath, LinkOption.NOFOLLOW_LINKS);
        String method = checkSha ? "full" : "bt_pieces";

        if (metaExists) {
            byte[] metaBytes;
            try {
                metaBytes = TorrentValidation.readMetadata(metaPath);
                SinglePassTorrentHash.parseAndValidateMeta(metaBytes, expectedId, fileName, actualSize);
            } catch (IOException | IllegalArgumentException corruptMeta) {
                return FileVerificationResult.fail(
                        "invalid_torrent_metadata",
                        "Cached torrent metadata invalid for " + fileName + ": " + corruptMeta.getMessage(),
                        "bt_pieces", null, null, before);
            }

            SinglePassTorrentHash.VerifyResult verified;
            try {
                verified = SinglePassTorrentHash.verifyAgainstMeta(
                        data, metaBytes, expectedId, fileName, actualSize, checkSha);
            } catch (IOException unreadable) {
                return FileVerificationResult.fail(
                        "file_changed_during_check", unreadable.getMessage(), method, null, null, before);
            }
            List<Number> after = LocalFileEvidence.stamp(data);
            if (verified.changedDuringRead() || after == null || !before.equals(after)) {
                if (!retried && ctimeOnlyChange(before, after) && !verified.changedDuringRead()) {
                    return verifyOnce(realRoot, request, true);
                }
                return FileVerificationResult.fail(
                        "file_changed_during_check",
                        "File changed before verification completed: " + fileName,
                        method, verified.sha256(), expectedId, before);
            }
            if (checkSha && !expectedSha256.equals(verified.sha256())) {
                return FileVerificationResult.fail(
                        "sha256_mismatch",
                        "SHA-256 mismatch for " + fileName
                                + ": expected " + expectedSha256 + ", got " + verified.sha256(),
                        "sha256", verified.sha256(), expectedId, before);
            }
            if (!verified.piecesValid()) {
                return FileVerificationResult.fail(
                        "bt_piece_mismatch",
                        "BT piece hash verification failed for " + fileName,
                        "bt_pieces", verified.sha256(), expectedId, before);
            }
            return FileVerificationResult.ok(method, verified.sha256(), expectedId, before, false);
        }

        // .btmeta missing: either fail fast or build + verify SHA-256 + info_hash in ONE single pass!
        if (!request.createMissingBtMeta()) {
            return FileVerificationResult.fail(
                    "metadata_not_cached",
                    "Cached torrent metadata missing for " + fileName,
                    "bt_pieces", null, null, before);
        }

        SinglePassTorrentHash.BuildResult built;
        try {
            built = SinglePassTorrentHash.hashAndBuild(data, DEFAULT_PIECE_SIZE, "FreeQuantDB", checkSha);
        } catch (IOException | IllegalArgumentException error) {
            return FileVerificationResult.fail(
                    "file_changed_during_check", error.getMessage(), method, null, null, before);
        }
        List<Number> after = LocalFileEvidence.stamp(data);
        if (built.changedDuringRead() || after == null || !before.equals(after)) {
            if (!retried && ctimeOnlyChange(before, after) && !built.changedDuringRead()) {
                return verifyOnce(realRoot, request, true);
            }
            return FileVerificationResult.fail(
                    "file_changed_during_check",
                    "File changed while verifying integrity: " + fileName,
                    method, built.sha256(), built.infoHash(), before);
        }
        if (checkSha && !expectedSha256.equals(built.sha256())) {
            return FileVerificationResult.fail(
                    "sha256_mismatch",
                    "SHA-256 mismatch for " + fileName
                            + ": expected " + expectedSha256 + ", got " + built.sha256(),
                    "sha256", built.sha256(), built.infoHash(), before);
        }
        if (!expectedId.equals(built.infoHash())) {
            return FileVerificationResult.fail(
                    "bt_identity_mismatch",
                    "BT info_hash mismatch for " + fileName
                            + ": expected " + expectedId + ", computed " + built.infoHash(),
                    "bt_pieces", built.sha256(), built.infoHash(), before);
        }
        FileOperations.writeAtomic(metaPath, built.metadata(), false);
        return FileVerificationResult.ok(method, built.sha256(), built.infoHash(), before, true);
    }

    /**
     * Unified data-side batch handler for {@code torrent.create_batch} (reused by both local mode
     * and {@code DataLocalWorker} with bounded {@code ioConcurrency} and single-pass hashing).
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> executeDataSideCreateTorrents(
            Path root, Map<String, Object> payload, int ioConcurrency, Consumer<Map<String, Object>> onProgress) {
        List<Map<String, Object>> items = payload.get("items") instanceof List<?> raw
                ? (List<Map<String, Object>>) raw : List.of();
        long startNanos = System.nanoTime();
        var totalBytes = new AtomicLong();
        var doneCount = new AtomicInteger();
        int total = items.size();

        List<Map<String, Object>> results = runBounded(items, ioConcurrency, item -> {
            String relPath = String.valueOf(item.getOrDefault("path", ""));
            int pieceSize = item.get("piece_size") instanceof Number n ? n.intValue() : DEFAULT_PIECE_SIZE;
            String creator = item.get("creator") instanceof String s ? s : "FreeQuantDB";
            boolean includeSha256 = Boolean.TRUE.equals(item.get("include_sha256"));
            var row = new LinkedHashMap<String, Object>();
            row.put("path", relPath);
            try {
                Path file = LocalFileEvidence.readable(root, relPath);
                var built = SinglePassTorrentHash.hashAndBuild(file, pieceSize, creator, includeSha256);
                if (built.changedDuringRead()) {
                    throw new IllegalStateException("文件在生成磁力期间发生变化：" + relPath);
                }
                long bytes = totalBytes.addAndGet(built.bytesRead());
                row.put("status", "ok");
                row.put("identity", built.infoHash());
                row.put("metadata", Base64.getEncoder().encodeToString(built.metadata()));
                row.put("size", built.size());
                row.put("bytes_read", built.bytesRead());
                row.put("stamp", built.stamp());
                if (built.sha256() != null) row.put("sha256", built.sha256());
                emitBatchProgress(onProgress, "torrent.create_batch", doneCount.incrementAndGet(), total, bytes, relPath);
            } catch (Exception error) {
                row.put("status", "error");
                row.put("error", Objects.toString(error.getMessage(), error.getClass().getSimpleName()));
                emitBatchProgress(onProgress, "torrent.create_batch", doneCount.incrementAndGet(), total, totalBytes.get(), relPath);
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

    /**
     * Unified data-side batch handler for {@code file.digest_batch} (reused by both local mode
     * and {@code DataLocalWorker} with bounded {@code ioConcurrency}).
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> executeDataSideDigestBatch(
            Path root, Map<String, Object> payload, int ioConcurrency, Consumer<Map<String, Object>> onProgress) {
        List<String> paths = payload.get("paths") instanceof List<?> raw
                ? (List<String>) raw : List.of();
        long startNanos = System.nanoTime();
        var totalBytes = new AtomicLong();
        var doneCount = new AtomicInteger();
        int total = paths.size();

        List<Map<String, Object>> results = runBounded(paths, ioConcurrency, rel -> {
            var row = new LinkedHashMap<String, Object>();
            row.put("path", rel);
            try {
                Path file = LocalFileEvidence.readable(root, rel);
                var digested = FileOperations.digestWithStamp(file);
                long bytes = totalBytes.addAndGet(digested.bytesRead());
                row.put("status", "ok");
                row.put("sha256", HexFormat.of().formatHex(digested.digest()));
                row.put("bytes_read", digested.bytesRead());
                row.put("stamp", digested.stamp());
                emitBatchProgress(onProgress, "file.digest_batch", doneCount.incrementAndGet(), total, bytes, rel);
            } catch (NoSuchFileException missing) {
                row.put("status", "missing");
                emitBatchProgress(onProgress, "file.digest_batch", doneCount.incrementAndGet(), total, totalBytes.get(), rel);
            } catch (Exception error) {
                row.put("status", "error");
                row.put("error", Objects.toString(error.getMessage(), error.getClass().getSimpleName()));
                emitBatchProgress(onProgress, "file.digest_batch", doneCount.incrementAndGet(), total, totalBytes.get(), rel);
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

    /** Execute a batch in original order with bounded concurrency {@code [1, 8]}. */
    public static <T, R> List<R> runBounded(List<T> items, int ioConcurrency, java.util.function.Function<T, R> fn) {
        int threads = Math.max(1, Math.min(8, ioConcurrency));
        if (threads <= 1 || items.size() <= 1) {
            var out = new ArrayList<R>(items.size());
            for (T item : items) {
                if (Thread.currentThread().isInterrupted()) break;
                out.add(fn.apply(item));
            }
            return out;
        }
        ExecutorService pool = Executors.newFixedThreadPool(Math.min(threads, items.size()));
        try {
            var futures = new ArrayList<CompletableFuture<R>>(items.size());
            for (T item : items) {
                futures.add(CompletableFuture.supplyAsync(() -> fn.apply(item), pool));
            }
            var out = new ArrayList<R>(items.size());
            for (var future : futures) {
                out.add(future.join());
            }
            return out;
        } finally {
            pool.shutdownNow();
        }
    }

    private static void emitBatchProgress(
            Consumer<Map<String, Object>> onProgress,
            String operation,
            int done,
            int total,
            long bytesRead,
            String detail) {
        if (onProgress == null) return;
        var data = new LinkedHashMap<String, Object>();
        data.put("operation", operation);
        data.put("done", done);
        data.put("total", total);
        data.put("bytes_read", bytesRead);
        data.put("detail", detail);
        onProgress.accept(data);
    }
}
