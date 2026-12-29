package org.freequantdb.infrastructure.metainfo;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;

/**
 * Pure-Java single-pass SHA-256 and BitTorrent v1 metainfo/piece-hash engine.
 *
 * <p>Reads each file sequentially ONCE to compute both SHA-256 and BitTorrent v1 piece SHA-1
 * digests (or build canonical single-file v1 {@code .btmeta} bytes), eliminating double reads
 * and platform-specific {@code jlibtorrent} JNI dependencies during verification, adoption,
 * aggregation, and remote worker execution.
 */
public final class SinglePassTorrentHash {
    public static final int DEFAULT_PIECE_SIZE = 256 * 1024;
    public static final int MAX_METADATA = TorrentValidation.MAX_METADATA;
    private static final int READ_CHUNK = 256 * 1024;

    private SinglePassTorrentHash() {}

    public record ParsedMeta(
            String infoHash,
            String name,
            long length,
            int pieceLength,
            byte[] pieces) {
        public int pieceCount() {
            return pieces.length / 20;
        }
    }

    public record BuildResult(
            String sha256,
            String infoHash,
            byte[] metadata,
            long size,
            int pieceLength,
            List<Number> stamp,
            long bytesRead,
            boolean changedDuringRead) {}

    public record VerifyResult(
            boolean piecesValid,
            String sha256,
            String infoHash,
            long size,
            int pieceLength,
            List<Number> stamp,
            long bytesRead,
            boolean changedDuringRead) {}

    /**
     * Parse and strictly validate a single-file BitTorrent v1 {@code .btmeta} payload purely in
     * Java, enforcing the exact same security and structural invariants as
     * {@link TorrentValidation#validate}.
     */
    public static ParsedMeta parseAndValidateMeta(
            byte[] metadata, String expectedInfoHash, String expectedName, Long expectedSize) {
        if (metadata == null || metadata.length == 0) {
            throw new IllegalArgumentException("Missing torrent metadata");
        }
        if (metadata.length > MAX_METADATA) {
            throw new IllegalArgumentException("Torrent metadata too large");
        }
        if (expectedName != null) {
            TorrentValidation.basename(expectedName);
        }

        BencodeReader reader = new BencodeReader(metadata);
        if (reader.peek() != 'd') {
            throw new IllegalArgumentException("Torrent metadata must be a bencoded dictionary");
        }
        reader.pos++; // skip 'd'

        int infoStart = -1;
        int infoEnd = -1;
        while (reader.hasRemaining() && reader.peek() != 'e') {
            String key = reader.readKeyAscii();
            if ("info".equals(key)) {
                infoStart = reader.pos;
                reader.skipValue();
                infoEnd = reader.pos;
            } else {
                reader.skipValue();
            }
        }
        reader.expect('e');
        if (reader.hasRemaining()) {
            throw new IllegalArgumentException("Trailing bytes in torrent metadata");
        }
        if (infoStart < 0 || infoEnd <= infoStart) {
            throw new IllegalArgumentException("Daily torrent must contain exactly one v1 file");
        }

        // Parse the info dictionary and enforce strict single-file v1 contract.
        BencodeReader infoReader = new BencodeReader(metadata, infoStart, infoEnd);
        if (infoReader.peek() != 'd') {
            throw new IllegalArgumentException("Daily torrent must contain exactly one v1 file");
        }
        infoReader.pos++;

        byte[] nameBytes = null;
        Long length = null;
        Long pieceLength = null;
        byte[] pieces = null;
        byte[] prevKey = null;

        while (infoReader.hasRemaining() && infoReader.peek() != 'e') {
            byte[] keyBytes = infoReader.readByteString();
            if (prevKey != null && Arrays.compareUnsigned(prevKey, keyBytes) >= 0) {
                throw new IllegalArgumentException("Torrent info dictionary keys must be strictly sorted");
            }
            prevKey = keyBytes;
            String key = new String(keyBytes, StandardCharsets.ISO_8859_1);
            switch (key) {
                case "files", "file tree", "meta version" ->
                        throw new IllegalArgumentException("Daily torrent must contain exactly one v1 file");
                case "symlink path" ->
                        throw new IllegalArgumentException("Symlinks in torrents are forbidden");
                case "attr" -> {
                    if (infoReader.peek() >= '0' && infoReader.peek() <= '9') {
                        String attr = new String(infoReader.readByteString(), StandardCharsets.ISO_8859_1);
                        if (attr.contains("l")) {
                            throw new IllegalArgumentException("Symlinks in torrents are forbidden");
                        }
                    } else {
                        infoReader.skipValue();
                    }
                }
                case "name" -> {
                    if (infoReader.peek() < '0' || infoReader.peek() > '9') {
                        throw new IllegalArgumentException("Invalid torrent filename encoding");
                    }
                    nameBytes = infoReader.readByteString();
                }
                case "length" -> {
                    if (infoReader.peek() != 'i') {
                        throw new IllegalArgumentException("Torrent metadata does not match trusted daily manifest");
                    }
                    length = infoReader.readInteger();
                }
                case "piece length" -> {
                    if (infoReader.peek() != 'i') {
                        throw new IllegalArgumentException("Invalid or unsupported piece length");
                    }
                    pieceLength = infoReader.readInteger();
                }
                case "pieces" -> {
                    if (infoReader.peek() < '0' || infoReader.peek() > '9') {
                        throw new IllegalArgumentException("Invalid daily piece-hash coverage");
                    }
                    pieces = infoReader.readByteString();
                }
                default -> infoReader.skipValue();
            }
        }
        infoReader.expect('e');
        if (infoReader.hasRemaining()) {
            throw new IllegalArgumentException("Malformed torrent info dictionary");
        }

        if (nameBytes == null) {
            throw new IllegalArgumentException("Invalid torrent filename encoding");
        }
        String name;
        try {
            name = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(nameBytes))
                    .toString();
        } catch (CharacterCodingException badUtf8) {
            throw new IllegalArgumentException("Invalid torrent filename encoding", badUtf8);
        }
        TorrentValidation.basename(name);

        if (length == null || length <= 0 || (expectedSize != null && expectedSize.longValue() != length.longValue())) {
            throw new IllegalArgumentException("Torrent metadata does not match trusted daily manifest");
        }
        if (pieceLength == null || pieceLength <= 0 || pieceLength > MAX_METADATA) {
            throw new IllegalArgumentException("Invalid or unsupported piece length");
        }
        long count = 1L + (length - 1L) / pieceLength;
        if (pieces == null || count > MAX_METADATA / 20 || count * 20L != pieces.length) {
            throw new IllegalArgumentException("Invalid daily piece-hash coverage");
        }

        MessageDigest sha1 = digest("SHA-1");
        sha1.update(metadata, infoStart, infoEnd - infoStart);
        String actualInfoHash = HexFormat.of().formatHex(sha1.digest());

        if (expectedInfoHash != null && !expectedInfoHash.toLowerCase(Locale.ROOT).equals(actualInfoHash)) {
            throw new IllegalArgumentException("Torrent metadata does not match trusted daily manifest");
        }
        if (expectedName != null && !expectedName.equals(name)) {
            throw new IllegalArgumentException("Torrent metadata does not match trusted daily manifest");
        }
        return new ParsedMeta(actualInfoHash, name, length, pieceLength.intValue(), pieces);
    }

    /**
     * Read {@code file} ONCE sequentially to compute its BitTorrent v1 {@code info_hash},
     * canonical {@code .btmeta} bytes, and optionally its {@code SHA-256} digest.
     */
    public static BuildResult hashAndBuild(
            Path file, int pieceSize, String creator, boolean computeSha256) throws IOException {
        return hashAndBuild(file, pieceSize, creator, computeSha256, Instant.now().getEpochSecond());
    }

    static BuildResult hashAndBuild(
            Path file, int pieceSize, String creator, boolean computeSha256, long creationEpochSeconds)
            throws IOException {
        if (pieceSize <= 0 || pieceSize > MAX_METADATA) {
            throw new IllegalArgumentException("Invalid or unsupported piece length: " + pieceSize);
        }
        String fileName = TorrentValidation.basename(file.getFileName().toString());
        List<Number> before = LocalFileEvidence.stamp(file);
        if (before == null) {
            throw new IOException("Missing file: " + file);
        }
        long expectedSize = before.get(2).longValue();
        if (expectedSize <= 0) {
            throw new IllegalArgumentException("BitTorrent v1 requires a non-empty file: " + fileName);
        }

        MessageDigest sha256 = computeSha256 ? digest("SHA-256") : null;
        PieceAccumulator pieces = new PieceAccumulator(pieceSize);
        long totalRead = 0L;
        byte[] buffer = new byte[(int) Math.max(1L, Math.min(READ_CHUNK, expectedSize))];
        try (InputStream in = Files.newInputStream(file)) {
            for (int n; (n = in.read(buffer)) != -1; ) {
                if (n <= 0) continue;
                if (sha256 != null) sha256.update(buffer, 0, n);
                pieces.update(buffer, 0, n);
                totalRead += n;
            }
        }
        List<Number> after = LocalFileEvidence.stamp(file);
        boolean changed = after == null || totalRead != expectedSize || !sameContentStamp(before, after);
        EncodedTorrent encoded = pieces.finish(fileName, totalRead, creator, creationEpochSeconds);
        String shaHex = sha256 == null ? null : HexFormat.of().formatHex(sha256.digest());
        return new BuildResult(
                shaHex,
                encoded.infoHash(),
                encoded.metadata(),
                totalRead,
                pieceSize,
                before,
                totalRead,
                changed);
    }

    /**
     * Read {@code file} ONCE sequentially to verify every BitTorrent v1 piece against
     * {@code cachedMeta} AND optionally compute the file's {@code SHA-256} digest in the same pass.
     */
    public static VerifyResult verifyAgainstMeta(
            Path file,
            byte[] cachedMeta,
            String expectedInfoHash,
            String expectedName,
            Long expectedSize,
            boolean computeSha256) throws IOException {
        ParsedMeta parsed = parseAndValidateMeta(cachedMeta, expectedInfoHash, expectedName, expectedSize);
        List<Number> before = LocalFileEvidence.stamp(file);
        if (before == null) {
            throw new IOException("Missing file: " + file);
        }
        long actualSize = before.get(2).longValue();
        if (actualSize != parsed.length()) {
            return new VerifyResult(false, null, parsed.infoHash(), actualSize, parsed.pieceLength(), before, 0L, false);
        }

        MessageDigest sha256 = computeSha256 ? digest("SHA-256") : null;
        MessageDigest pieceSha1 = digest("SHA-1");
        int pieceLength = parsed.pieceLength();
        byte[] expectedPieces = parsed.pieces();
        int pieceIndex = 0;
        int piecePos = 0;
        boolean allPiecesMatch = true;
        long totalRead = 0L;

        byte[] buffer = new byte[(int) Math.max(1L, Math.min(READ_CHUNK, actualSize))];
        try (InputStream in = Files.newInputStream(file)) {
            for (int n; (n = in.read(buffer)) != -1; ) {
                if (n <= 0) continue;
                if (sha256 != null) sha256.update(buffer, 0, n);
                totalRead += n;

                int off = 0;
                int rem = n;
                while (rem > 0) {
                    int take = Math.min(rem, pieceLength - piecePos);
                    pieceSha1.update(buffer, off, take);
                    piecePos += take;
                    off += take;
                    rem -= take;
                    if (piecePos == pieceLength) {
                        if (!pieceMatches(pieceSha1.digest(), expectedPieces, pieceIndex)) {
                            allPiecesMatch = false;
                            if (!computeSha256) {
                                List<Number> afterEarly = LocalFileEvidence.stamp(file);
                                boolean changedEarly = afterEarly == null || !sameContentStamp(before, afterEarly);
                                return new VerifyResult(
                                        false, null, parsed.infoHash(), actualSize, pieceLength, before, totalRead, changedEarly);
                            }
                        }
                        pieceIndex++;
                        piecePos = 0;
                    }
                }
            }
        }
        if (piecePos > 0) {
            if (!pieceMatches(pieceSha1.digest(), expectedPieces, pieceIndex)) {
                allPiecesMatch = false;
            }
            pieceIndex++;
        }
        if (totalRead != parsed.length() || pieceIndex != parsed.pieceCount()) {
            allPiecesMatch = false;
        }
        List<Number> after = LocalFileEvidence.stamp(file);
        boolean changed = after == null || totalRead != actualSize || !sameContentStamp(before, after);
        String shaHex = sha256 == null ? null : HexFormat.of().formatHex(sha256.digest());
        return new VerifyResult(
                allPiecesMatch && !changed,
                shaHex,
                parsed.infoHash(),
                actualSize,
                pieceLength,
                before,
                totalRead,
                changed);
    }

    /** Check whether a cached {@code .btmeta} file on disk matches expected metadata purely in Java. */
    public static ParsedMeta checkCachedFile(
            Path metaFile, String expectedInfoHash, String expectedName, Long expectedSize) throws IOException {
        return parseAndValidateMeta(TorrentValidation.readMetadata(metaFile), expectedInfoHash, expectedName, expectedSize);
    }

    public record EncodedTorrent(String infoHash, byte[] metadata, int pieceLength) {}

    /**
     * Streaming BitTorrent v1 single-file piece accumulator that can run inside an output stream
     * (such as {@code ParquetConcatenator}) to produce {@code info_hash} and {@code .btmeta}
     * with zero additional disk read.
     */
    public static final class PieceAccumulator {
        private final int pieceSize;
        private final MessageDigest pieceSha1;
        private final ByteArrayOutputStream pieceHashes;
        private int inCurrentPiece;
        private long totalBytes;

        public PieceAccumulator(int pieceSize) {
            if (pieceSize <= 0 || pieceSize > MAX_METADATA) {
                throw new IllegalArgumentException("Invalid piece size: " + pieceSize);
            }
            this.pieceSize = pieceSize;
            this.pieceSha1 = digest("SHA-1");
            this.pieceHashes = new ByteArrayOutputStream(2048);
        }

        public void update(byte value) {
            pieceSha1.update(value);
            inCurrentPiece++;
            totalBytes++;
            if (inCurrentPiece == pieceSize) {
                flushPiece();
            }
        }

        public void update(byte[] bytes, int off, int len) {
            int pos = off;
            int rem = len;
            while (rem > 0) {
                int take = Math.min(rem, pieceSize - inCurrentPiece);
                pieceSha1.update(bytes, pos, take);
                inCurrentPiece += take;
                totalBytes += take;
                pos += take;
                rem -= take;
                if (inCurrentPiece == pieceSize) {
                    flushPiece();
                }
            }
        }

        public EncodedTorrent finish(String fileName, long expectedLength, String creator) {
            return finish(fileName, expectedLength, creator, Instant.now().getEpochSecond());
        }

        public EncodedTorrent finish(
                String fileName, long expectedLength, String creator, long creationEpochSeconds) {
            TorrentValidation.basename(fileName);
            if (inCurrentPiece > 0) {
                flushPiece();
            }
            if (totalBytes <= 0 || totalBytes != expectedLength) {
                throw new IllegalArgumentException(
                        "Streamed byte count mismatch: expected " + expectedLength + ", hashed " + totalBytes);
            }
            byte[] pieces = pieceHashes.toByteArray();
            byte[] infoBytes = encodeInfoDict(fileName, totalBytes, pieceSize, pieces);
            String infoHash = HexFormat.of().formatHex(digest("SHA-1").digest(infoBytes));
            byte[] metadata = encodeTopLevel(creator, creationEpochSeconds, infoBytes);
            return new EncodedTorrent(infoHash, metadata, pieceSize);
        }

        private void flushPiece() {
            byte[] hash = pieceSha1.digest();
            pieceHashes.write(hash, 0, hash.length);
            inCurrentPiece = 0;
        }
    }

    private static byte[] encodeInfoDict(String fileName, long length, int pieceSize, byte[] pieces) {
        byte[] nameUtf8 = fileName.getBytes(StandardCharsets.UTF_8);
        var out = new ByteArrayOutputStream(64 + nameUtf8.length + pieces.length);
        // Keys strictly sorted in raw byte order: "length", "name", "piece length", "pieces".
        writeAscii(out, "d6:lengthi");
        writeAscii(out, Long.toString(length));
        writeAscii(out, "e4:name");
        writeAscii(out, Integer.toString(nameUtf8.length));
        out.write(':');
        out.write(nameUtf8, 0, nameUtf8.length);
        writeAscii(out, "12:piece lengthi");
        writeAscii(out, Integer.toString(pieceSize));
        writeAscii(out, "e6:pieces");
        writeAscii(out, Integer.toString(pieces.length));
        out.write(':');
        out.write(pieces, 0, pieces.length);
        out.write('e');
        return out.toByteArray();
    }

    private static byte[] encodeTopLevel(String creator, long creationEpochSeconds, byte[] infoBytes) {
        var out = new ByteArrayOutputStream(64 + infoBytes.length);
        // Keys strictly sorted in raw byte order: "created by", "creation date", "info".
        out.write('d');
        if (creator != null && !creator.isEmpty()) {
            byte[] creatorUtf8 = creator.getBytes(StandardCharsets.UTF_8);
            writeAscii(out, "10:created by");
            writeAscii(out, Integer.toString(creatorUtf8.length));
            out.write(':');
            out.write(creatorUtf8, 0, creatorUtf8.length);
        }
        if (creationEpochSeconds > 0) {
            writeAscii(out, "13:creation datei");
            writeAscii(out, Long.toString(creationEpochSeconds));
            out.write('e');
        }
        writeAscii(out, "4:info");
        out.write(infoBytes, 0, infoBytes.length);
        out.write('e');
        return out.toByteArray();
    }

    private static void writeAscii(ByteArrayOutputStream out, String text) {
        byte[] bytes = text.getBytes(StandardCharsets.US_ASCII);
        out.write(bytes, 0, bytes.length);
    }

    private static boolean pieceMatches(byte[] actualPiece, byte[] expectedPieces, int pieceIndex) {
        int off = pieceIndex * 20;
        if (off < 0 || off + 20 > expectedPieces.length) return false;
        return Arrays.equals(actualPiece, 0, 20, expectedPieces, off, off + 20);
    }

    private static boolean sameContentStamp(List<Number> before, List<Number> after) {
        if (before == null || after == null || before.size() < 4 || after.size() < 4) return false;
        // Compare (dev, ino, size, mtime_ns); hardlink creation may bump ctime_ns only.
        return before.subList(0, 4).equals(after.subList(0, 4));
    }

    private static MessageDigest digest(String algorithm) {
        try {
            return MessageDigest.getInstance(algorithm);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    /** Minimal strict Bencode cursor for single-file v1 torrent validation. */
    private static final class BencodeReader {
        private final byte[] data;
        private final int limit;
        int pos;

        BencodeReader(byte[] data) {
            this(data, 0, data.length);
        }

        BencodeReader(byte[] data, int start, int limit) {
            this.data = data;
            this.pos = start;
            this.limit = limit;
        }

        boolean hasRemaining() {
            return pos < limit;
        }

        int peek() {
            if (pos >= limit) throw new IllegalArgumentException("Unexpected end of bencoded torrent");
            return data[pos] & 0xFF;
        }

        void expect(char ch) {
            if (peek() != ch) {
                throw new IllegalArgumentException("Malformed bencoded torrent: expected '" + ch + "'");
            }
            pos++;
        }

        String readKeyAscii() {
            return new String(readByteString(), StandardCharsets.ISO_8859_1);
        }

        byte[] readByteString() {
            int lenStart = pos;
            while (hasRemaining() && data[pos] != ':') {
                byte b = data[pos];
                if (b < '0' || b > '9') {
                    throw new IllegalArgumentException("Invalid bencode string length");
                }
                pos++;
            }
            if (!hasRemaining() || pos == lenStart) {
                throw new IllegalArgumentException("Invalid bencode string length");
            }
            if (pos - lenStart > 1 && data[lenStart] == '0') {
                throw new IllegalArgumentException("Non-canonical bencode string length");
            }
            long len = Long.parseLong(new String(data, lenStart, pos - lenStart, StandardCharsets.US_ASCII));
            pos++; // skip ':'
            if (len < 0 || len > limit - pos) {
                throw new IllegalArgumentException("Truncated bencode byte string");
            }
            byte[] out = Arrays.copyOfRange(data, pos, pos + (int) len);
            pos += (int) len;
            return out;
        }

        long readInteger() {
            expect('i');
            int start = pos;
            while (hasRemaining() && data[pos] != 'e') {
                pos++;
            }
            if (!hasRemaining() || pos == start) {
                throw new IllegalArgumentException("Malformed bencode integer");
            }
            String num = new String(data, start, pos - start, StandardCharsets.US_ASCII);
            pos++; // skip 'e'
            if (num.equals("-0") || (num.length() > 1 && num.startsWith("0"))
                    || (num.length() > 2 && num.startsWith("-0"))) {
                throw new IllegalArgumentException("Non-canonical bencode integer: " + num);
            }
            try {
                return Long.parseLong(num);
            } catch (NumberFormatException bad) {
                throw new IllegalArgumentException("Invalid bencode integer: " + num, bad);
            }
        }

        void skipValue() {
            int ch = peek();
            if (ch == 'i') {
                readInteger();
            } else if (ch == 'l') {
                pos++;
                while (peek() != 'e') skipValue();
                pos++;
            } else if (ch == 'd') {
                pos++;
                while (peek() != 'e') {
                    readByteString();
                    skipValue();
                }
                pos++;
            } else if (ch >= '0' && ch <= '9') {
                skipByteString();
            } else {
                throw new IllegalArgumentException("Unexpected bencode token");
            }
        }

        private void skipByteString() {
            int lenStart = pos;
            while (hasRemaining() && data[pos] != ':') {
                byte b = data[pos];
                if (b < '0' || b > '9') {
                    throw new IllegalArgumentException("Invalid bencode string length");
                }
                pos++;
            }
            if (!hasRemaining() || pos == lenStart) {
                throw new IllegalArgumentException("Invalid bencode string length");
            }
            long len = Long.parseLong(new String(data, lenStart, pos - lenStart, StandardCharsets.US_ASCII));
            pos++;
            if (len < 0 || len > limit - pos) {
                throw new IllegalArgumentException("Truncated bencode byte string");
            }
            pos += (int) len;
        }
    }
}
