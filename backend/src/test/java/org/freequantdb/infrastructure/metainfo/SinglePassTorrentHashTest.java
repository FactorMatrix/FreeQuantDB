package org.freequantdb.infrastructure.metainfo;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Verifies 100% protocol equivalence between pure-Java {@link SinglePassTorrentHash} and native
 * {@link TorrentJobs} / {@link TorrentValidation} across synthetic boundary sizes and real
 * historical official packages.
 */
class SinglePassTorrentHashTest {
    @TempDir Path tempDir;

    @Test
    void matchesNativeTorrentJobsAcrossBoundaryAndMultiPieceSizes() throws Exception {
        int[] sizes = {1, 47, 262_143, 262_144, 262_145, 524_288, 700_003};
        var rng = new Random(42L);
        for (int size : sizes) {
            Path file = tempDir.resolve("sample_" + size + ".parquet");
            byte[] payload = new byte[size];
            rng.nextBytes(payload);
            Files.write(file, payload);

            String expectedSha256 = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(payload));
            var nativeTorrent = TorrentJobs.create(file, 262_144, "FreeQuantDB");
            var singlePass = SinglePassTorrentHash.hashAndBuild(file, 262_144, "FreeQuantDB", true);

            assertFalse(singlePass.changedDuringRead());
            assertEquals(expectedSha256, singlePass.sha256());
            assertEquals(size, singlePass.size());
            assertEquals(size, singlePass.bytesRead());
            assertEquals(nativeTorrent.identity(), singlePass.infoHash(),
                    "info_hash must match libtorrent identically for size=" + size);

            // Native TorrentValidation & TorrentJobs must accept our pure-Java .btmeta verbatim.
            TorrentValidation.checkedMetadata(singlePass.metadata(), nativeTorrent.identity(), file.getFileName().toString(), size, false);
            assertTrue(TorrentJobs.verify(file, singlePass.metadata()));

            // Pure-Java single-pass verifyAgainstMeta must accept BOTH native .btmeta and our .btmeta.
            var verifyNative = SinglePassTorrentHash.verifyAgainstMeta(
                    file, nativeTorrent.bytes(), nativeTorrent.identity(), file.getFileName().toString(), (long) size, true);
            assertTrue(verifyNative.piecesValid());
            assertEquals(expectedSha256, verifyNative.sha256());
            assertEquals(size, verifyNative.bytesRead());

            var verifyOwn = SinglePassTorrentHash.verifyAgainstMeta(
                    file, singlePass.metadata(), singlePass.infoHash(), file.getFileName().toString(), (long) size, true);
            assertTrue(verifyOwn.piecesValid());
            assertEquals(expectedSha256, verifyOwn.sha256());

            // Flip 1 byte -> verification must fail immediately and report mismatched SHA-256.
            payload[size / 2] ^= 0x01;
            Files.write(file, payload);
            var verifyCorrupt = SinglePassTorrentHash.verifyAgainstMeta(
                    file, nativeTorrent.bytes(), nativeTorrent.identity(), file.getFileName().toString(), (long) size, true);
            assertFalse(verifyCorrupt.piecesValid());
            assertNotEquals(expectedSha256, verifyCorrupt.sha256());
        }
    }

    @Test
    void supportsNonDefaultPieceSizesFromCachedMeta() throws Exception {
        Path file = tempDir.resolve("custom_piece.parquet");
        byte[] payload = new byte[100_000];
        new Random(7L).nextBytes(payload);
        Files.write(file, payload);

        var nativeTorrent = TorrentJobs.create(file, 16_384, "ExternalPublisher");
        var verified = SinglePassTorrentHash.verifyAgainstMeta(
                file, nativeTorrent.bytes(), nativeTorrent.identity(), "custom_piece.parquet", (long) payload.length, true);
        assertTrue(verified.piecesValid());
        assertEquals(16_384, verified.pieceLength());
    }

    @Test
    void rejectsMalformedSymlinkAndMultiFileTorrents() {
        byte[] multiFile = "d4:infod5:filesld6:lengthi10e4:pathl5:a.txteee4:name3:dir12:piece lengthi16384e6:pieces20:12345678901234567890ee"
                .getBytes(StandardCharsets.ISO_8859_1);
        assertThrows(IllegalArgumentException.class,
                () -> SinglePassTorrentHash.parseAndValidateMeta(multiFile, null, null, null));

        byte[] symlinkAttr = "d4:infod4:attr1:l6:lengthi10e4:name5:a.txt12:piece lengthi16384e6:pieces20:12345678901234567890ee"
                .getBytes(StandardCharsets.ISO_8859_1);
        assertThrows(IllegalArgumentException.class,
                () -> SinglePassTorrentHash.parseAndValidateMeta(symlinkAttr, null, "a.txt", 10L));

        byte[] trailing = "d4:infod6:lengthi10e4:name5:a.txt12:piece lengthi16384e6:pieces20:12345678901234567890eeEXTRA"
                .getBytes(StandardCharsets.ISO_8859_1);
        assertThrows(IllegalArgumentException.class,
                () -> SinglePassTorrentHash.parseAndValidateMeta(trailing, null, "a.txt", 10L));
    }

    @Test
    void verifiesRealHistoricalOfficialPackagesIdentically() throws Exception {
        Path prodHistory = Path.of("/home/quant/colorful-data/FreeQuantDB-production/.state/history");
        if (!Files.isDirectory(prodHistory)) return;

        List<Path> metas;
        try (var stream = Files.walk(prodHistory, 2)) {
            metas = stream.filter(p -> p.getFileName().toString().endsWith(".parquet.btmeta"))
                    .sorted()
                    .limit(30)
                    .toList();
        }
        assertFalse(metas.isEmpty(), "Expected historical .btmeta fixtures when running on data host");
        int checked = 0;
        for (Path metaFile : metas) {
            String infoHash = metaFile.getParent().getFileName().toString();
            String metaName = metaFile.getFileName().toString();
            String parquetName = metaName.substring(0, metaName.length() - ".btmeta".length());
            Path parquetFile = metaFile.resolveSibling(parquetName);
            if (!Files.isRegularFile(parquetFile)) continue;
            long size = Files.size(parquetFile);
            if (size > 150L * 1024 * 1024) continue; // keep unit test fast (<2s); large files tested in live verification

            byte[] metaBytes = Files.readAllBytes(metaFile);
            var parsed = SinglePassTorrentHash.parseAndValidateMeta(metaBytes, infoHash, parquetName, size);
            assertEquals(infoHash, parsed.infoHash());
            assertEquals(size, parsed.length());

            var verified = SinglePassTorrentHash.verifyAgainstMeta(
                    parquetFile, metaBytes, infoHash, parquetName, size, true);
            assertTrue(verified.piecesValid(), "Historical piece mismatch for " + parquetFile);
            assertFalse(verified.changedDuringRead());

            var rebuilt = SinglePassTorrentHash.hashAndBuild(parquetFile, parsed.pieceLength(), "FreeQuantDB", true);
            assertEquals(infoHash, rebuilt.infoHash(), "Rebuilt info_hash mismatch for " + parquetFile);
            assertEquals(verified.sha256(), rebuilt.sha256(), "SHA-256 mismatch for " + parquetFile);
            TorrentValidation.checkedMetadata(rebuilt.metadata(), infoHash, parquetName, size, false);
            checked++;
        }
        assertTrue(checked >= 15, "Expected at least 15 historical packages verified, got " + checked);
    }
}
