package org.freequantdb.modules.validation.model;

import java.nio.file.Path;
import java.util.List;

/** Strong-typed domain models for unified local package integrity verification. */
public final class ValidationModels {
    private ValidationModels() {}

    /**
     * Explicit verification depth so callers choose only the checks required by their workflow
     * without re-running unnecessary full-file hashes.
     */
    public enum VerificationLevel {
        /** Check regular file existence and byte size only. */
        STAT_ONLY,
        /** Verify SHA-256 digest when an expected digest is provided. */
        SHA256,
        /** Verify BitTorrent v1 info-hash and piece hashes (creating cached .btmeta when absent). */
        BT_PIECES,
        /** Perform all applicable cryptographic checks (size, SHA-256 if present, BT pieces if magnet present). */
        FULL
    }

    public record FileVerificationRequest(
            Path root,
            Path dataFile,
            String expectedInfoHash,
            String expectedSha256,
            Long expectedSize,
            boolean hasMagnet,
            boolean createMissingBtMeta,
            VerificationLevel level) {

        public static FileVerificationRequest full(
                Path root, Path dataFile, String expectedInfoHash, String expectedSha256,
                Long expectedSize, boolean hasMagnet) {
            return new FileVerificationRequest(
                    root, dataFile, expectedInfoHash, expectedSha256, expectedSize,
                    hasMagnet, hasMagnet, VerificationLevel.FULL);
        }

        public static FileVerificationRequest btPiecesOnly(
                Path root, Path dataFile, String expectedInfoHash, Long expectedSize, boolean createMissingBtMeta) {
            return new FileVerificationRequest(
                    root, dataFile, expectedInfoHash, null, expectedSize,
                    true, createMissingBtMeta, VerificationLevel.BT_PIECES);
        }

        public static FileVerificationRequest sha256Only(
                Path root, Path dataFile, String expectedSha256, Long expectedSize) {
            return new FileVerificationRequest(
                    root, dataFile, null, expectedSha256, expectedSize,
                    false, false, VerificationLevel.SHA256);
        }
    }

    public record FileVerificationResult(
            boolean valid,
            String reason,
            String detail,
            String method,
            String actualSha256,
            String actualInfoHash,
            long observedSize,
            long observedMtimeNs,
            List<Number> stamp,
            boolean btMetaWritten) {

        public static FileVerificationResult ok(
                String method, String actualSha256, String actualInfoHash,
                List<Number> stamp, boolean btMetaWritten) {
            long size = stamp != null && stamp.size() >= 3 ? stamp.get(2).longValue() : -1L;
            long mtime = stamp != null && stamp.size() >= 4 ? stamp.get(3).longValue() : -1L;
            return new FileVerificationResult(
                    true, null, null, method, actualSha256, actualInfoHash, size, mtime,
                    stamp == null ? List.of() : List.copyOf(stamp), btMetaWritten);
        }

        public static FileVerificationResult fail(
                String reason, String detail, String method, String actualSha256, String actualInfoHash,
                List<Number> stamp) {
            long size = stamp != null && stamp.size() >= 3 ? stamp.get(2).longValue() : -1L;
            long mtime = stamp != null && stamp.size() >= 4 ? stamp.get(3).longValue() : -1L;
            return new FileVerificationResult(
                    false, reason, detail, method, actualSha256, actualInfoHash, size, mtime,
                    stamp == null ? List.of() : List.copyOf(stamp), false);
        }
    }
}
