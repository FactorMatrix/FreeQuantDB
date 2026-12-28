package org.freequantdb.modules.validation.service;

import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.infrastructure.metainfo.TorrentJobs;
import org.freequantdb.infrastructure.metainfo.TorrentValidation;
import org.freequantdb.modules.validation.model.ValidationModels.FileVerificationRequest;
import org.freequantdb.modules.validation.model.ValidationModels.FileVerificationResult;
import org.freequantdb.modules.validation.model.ValidationModels.VerificationLevel;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Single authoritative file integrity verifier for FreeQuantDB.
 *
 * <p>Consolidates size, SHA-256, BitTorrent v1 info-hash/piece verification, atomic {@code .btmeta}
 * materialization, TOCTOU file-change detection, and concurrent in-flight deduplication so
 * adoption, catalog hashing, package inspection, and publication verification all share one
 * implementation.
 */
@Service
public class FileIntegrityValidator {
    private static final int DEFAULT_PIECE_SIZE = 256 * 1024;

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
        String actualSha256 = null;
        String method = null;

        if (checkSha) {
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
            actualSha256 = HexFormat.of().formatHex(digested.digest());
            method = "sha256";
            if (!expectedSha256.equals(actualSha256)) {
                return FileVerificationResult.fail(
                        "sha256_mismatch",
                        "SHA-256 mismatch for " + data.getFileName()
                                + ": expected " + expectedSha256 + ", got " + actualSha256,
                        "sha256", actualSha256, null, before);
            }
        }

        boolean btMetaWritten = false;
        String verifiedInfoHash = request.expectedInfoHash();
        if (checkBt) {
            String expectedId = request.expectedInfoHash();
            Path metaPath = LocalFileEvidence.checked(
                    realRoot, ".state/history/" + expectedId + "/" + data.getFileName() + ".btmeta");
            boolean metaExists = Files.isRegularFile(metaPath, LinkOption.NOFOLLOW_LINKS);
            boolean needCreate = !metaExists;
            if (metaExists) {
                try {
                    TorrentValidation.checkCached(metaPath, expectedId, data.getFileName().toString(), actualSize);
                } catch (IOException | IllegalArgumentException corruptMeta) {
                    return FileVerificationResult.fail(
                            "invalid_torrent_metadata",
                            "Cached torrent metadata invalid for " + data.getFileName() + ": " + corruptMeta.getMessage(),
                            "bt_pieces", actualSha256, null, before);
                }
            }
            if (needCreate) {
                if (!request.createMissingBtMeta()) {
                    return FileVerificationResult.fail(
                            "metadata_not_cached",
                            "Cached torrent metadata missing for " + data.getFileName(),
                            "bt_pieces", actualSha256, null, before);
                }
                var candidate = TorrentJobs.create(data, DEFAULT_PIECE_SIZE, "FreeQuantDB");
                verifiedInfoHash = candidate.identity();
                if (!expectedId.equals(verifiedInfoHash)) {
                    return FileVerificationResult.fail(
                            "bt_identity_mismatch",
                            "BT info_hash mismatch for " + data.getFileName()
                                    + ": expected " + expectedId + ", computed " + verifiedInfoHash,
                            "bt_pieces", actualSha256, verifiedInfoHash, before);
                }
                List<Number> afterBt = LocalFileEvidence.stamp(data);
                if (!before.equals(afterBt)) {
                    if (!retried && ctimeOnlyChange(before, afterBt)) {
                        return verifyOnce(realRoot, request, true);
                    }
                    return FileVerificationResult.fail(
                            "file_changed_during_check",
                            "File changed while verifying BT identity: " + data.getFileName(),
                            "bt_pieces", actualSha256, verifiedInfoHash, before);
                }
                FileOperations.writeAtomic(metaPath, candidate.bytes(), false);
                btMetaWritten = true;
            } else {
                boolean pieceOk = TorrentJobs.verify(data, TorrentValidation.readMetadata(metaPath));
                if (!pieceOk) {
                    return FileVerificationResult.fail(
                            "bt_piece_mismatch",
                            "BT piece hash verification failed for " + data.getFileName(),
                            "bt_pieces", actualSha256, expectedId, before);
                }
            }
            method = checkSha ? "full" : "bt_pieces";
        }

        List<Number> after = LocalFileEvidence.stamp(data);
        if (after == null || !before.equals(after)) {
            if (!retried && ctimeOnlyChange(before, after)) {
                return verifyOnce(realRoot, request, true);
            }
            return FileVerificationResult.fail(
                    "file_changed_during_check",
                    "File changed before verification completed: " + data.getFileName(),
                    method, actualSha256, verifiedInfoHash, before);
        }
        return FileVerificationResult.ok(method, actualSha256, verifiedInfoHash, before, btMetaWritten);
    }
}
