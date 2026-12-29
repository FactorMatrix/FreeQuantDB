package org.freequantdb.infrastructure.parquet;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import org.apache.parquet.format.ColumnChunk;
import org.apache.parquet.format.ColumnMetaData;
import org.apache.parquet.format.Encoding;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.KeyValue;
import org.apache.parquet.format.PageEncodingStats;
import org.apache.parquet.format.RowGroup;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.schema.MessageType;
import org.freequantdb.infrastructure.metainfo.SinglePassTorrentHash;

/**
 * Deterministic, lossless, zero-recompression Parquet RowGroup concatenator.
 *
 * <p>Copies raw compressed column chunks byte-for-byte in input order using the bundled
 * {@code parquet-hadoop} writer with zero padding and canonical footer metadata so that:
 * <ul>
 *   <li>Any dataset schema, depth, or compression codec is supported without market rules.</li>
 *   <li>Concatenating daily -> year, monthly -> year, or mixed monthly + daily -> year produces
 *       bit-for-bit identical Parquet files (associative).</li>
 *   <li>Output bytes are identical across Windows, Linux x86_64, and Linux arm64.</li>
 *   <li>SHA-256 is computed in the same streaming pass with zero extra disk read.</li>
 * </ul>
 */
public final class ParquetConcatenator {
    public static final String ARROW_SCHEMA_KEY = "ARROW:schema";
    public static final String MINUTE_DAY_INDEX_KEY = "fqdb.trading_day_row_groups.v1";
    public static final String CREATED_BY = "FreeQuantDB-ParquetConcatenator-v1";

    private static final int BUFFER_SIZE = 1024 * 1024;
    private static final long DEFAULT_BLOCK_SIZE = 128L * 1024L * 1024L;
    private static final byte[] PARQUET_MAGIC = "PAR1".getBytes(StandardCharsets.US_ASCII);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final TypeReference<List<List<Object>>> MINUTE_INDEX_TYPE = new TypeReference<>() {};

    private ParquetConcatenator() {}

    public record ConcatResult(long rows, int rowGroups, long sizeBytes, String sha256) {}

    public record ConcatTorrentResult(
            long rows, int rowGroups, long sizeBytes, String sha256, String infoHash, byte[] btMetaBytes) {}

    /**
     * Losslessly concatenate ordered Parquet files into {@code output} without decompressing or
     * re-encoding column chunks.
     */
    public static ConcatResult concatenate(List<Path> inputs, Path output) throws IOException {
        var r = concatenateInternal(inputs, output, 0, null);
        return new ConcatResult(r.rows(), r.rowGroups(), r.sizeBytes(), r.sha256());
    }

    /**
     * Losslessly concatenate ordered Parquet files into {@code output} while streaming BOTH
     * SHA-256 and BitTorrent v1 piece SHA-1 / {@code .btmeta} in the exact same output write pass
     * (zero extra read-back of the concatenated archive).
     */
    public static ConcatTorrentResult concatenateWithTorrent(
            List<Path> inputs, Path output, int pieceSize, String creator) throws IOException {
        if (pieceSize <= 0) {
            throw new IllegalArgumentException("pieceSize must be positive");
        }
        return concatenateInternal(inputs, output, pieceSize, creator);
    }

    private static ConcatTorrentResult concatenateInternal(
            List<Path> inputs, Path output, int pieceSize, String creator) throws IOException {
        if (inputs == null || inputs.isEmpty()) {
            throw new IllegalArgumentException("At least one input Parquet file is required");
        }
        Objects.requireNonNull(output, "output");

        List<ParquetMetadata> footers = new ArrayList<>(inputs.size());
        for (Path input : inputs) {
            if (input == null || !Files.isRegularFile(input)) {
                throw new IllegalArgumentException("Missing input Parquet file: " + input);
            }
            footers.add(ParquetAccess.footer(input));
        }

        MessageType schema = footers.get(0).getFileMetaData().getSchema();
        Map<String, String> firstKv = footers.get(0).getFileMetaData().getKeyValueMetaData();
        String arrowSchema = firstKv.get(ARROW_SCHEMA_KEY);
        boolean hasMinuteIndex = firstKv.containsKey(MINUTE_DAY_INDEX_KEY);

        // Preserve any extra metadata key whose value is identical across all inputs.
        Map<String, String> commonExtra = new TreeMap<>();
        for (var entry : firstKv.entrySet()) {
            String key = entry.getKey();
            if (!ARROW_SCHEMA_KEY.equals(key) && !MINUTE_DAY_INDEX_KEY.equals(key)) {
                commonExtra.put(key, entry.getValue());
            }
        }

        TreeMap<String, List<Integer>> mergedMinuteIndex = hasMinuteIndex ? new TreeMap<>() : null;
        long totalRows = 0L;
        int totalRowGroups = 0;

        for (int i = 0; i < inputs.size(); i++) {
            ParquetMetadata footer = footers.get(i);
            MessageType nextSchema = footer.getFileMetaData().getSchema();
            if (!schema.equals(nextSchema)) {
                throw new IllegalArgumentException(
                        "Parquet schema mismatch during concatenation at " + inputs.get(i).getFileName());
            }
            Map<String, String> kv = footer.getFileMetaData().getKeyValueMetaData();
            if (!Objects.equals(arrowSchema, kv.get(ARROW_SCHEMA_KEY))) {
                throw new IllegalArgumentException(
                        "Arrow schema metadata mismatch during concatenation at " + inputs.get(i).getFileName());
            }
            boolean nextHasMinuteIndex = kv.containsKey(MINUTE_DAY_INDEX_KEY);
            if (nextHasMinuteIndex != hasMinuteIndex) {
                throw new IllegalArgumentException(
                        "Inconsistent trading-day row-group index metadata across inputs at "
                                + inputs.get(i).getFileName());
            }
            commonExtra.entrySet().removeIf(e -> !Objects.equals(e.getValue(), kv.get(e.getKey())));

            List<BlockMetaData> blocks = footer.getBlocks();
            int rgCount = blocks.size();
            if (hasMinuteIndex) {
                mergeMinuteIndex(kv.get(MINUTE_DAY_INDEX_KEY), rgCount, totalRowGroups, mergedMinuteIndex);
            }
            for (BlockMetaData block : blocks) {
                totalRows += block.getRowCount();
            }
            totalRowGroups += rgCount;
        }

        if (totalRows <= 0L || totalRowGroups <= 0) {
            throw new IllegalArgumentException("Input Parquet files contain no rows to concatenate");
        }

        TreeMap<String, String> finalMeta = new TreeMap<>(commonExtra);
        if (arrowSchema != null) {
            finalMeta.put(ARROW_SCHEMA_KEY, arrowSchema);
        }
        if (hasMinuteIndex) {
            finalMeta.put(MINUTE_DAY_INDEX_KEY, encodeMinuteIndex(mergedMinuteIndex));
        }

        Path parent = output.toAbsolutePath().normalize().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }

        var sink = new DigestingOutputFile(output, pieceSize);
        boolean succeeded = false;
        try {
            var writer = new ParquetFileWriter(
                    sink,
                    schema,
                    ParquetFileWriter.Mode.OVERWRITE,
                    DEFAULT_BLOCK_SIZE,
                    0);
            writer.start();
            for (int i = 0; i < inputs.size(); i++) {
                List<BlockMetaData> blocks = footers.get(i).getBlocks();
                if (blocks.isEmpty()) continue;
                try (SeekableInputStream stream = new ChannelSeekableInputStream(inputs.get(i))) {
                    writer.appendRowGroups(stream, blocks, false);
                }
            }
            sink.beginFooterCapture();
            writer.end(Collections.unmodifiableMap(finalMeta));
            succeeded = true;
        } finally {
            if (!succeeded) {
                try {
                    Files.deleteIfExists(output);
                } catch (IOException ignored) {
                    // Best-effort cleanup of failed temp output.
                }
            }
        }
        SinglePassTorrentHash.EncodedTorrent encoded = pieceSize > 0
                ? sink.finishTorrent(output.getFileName().toString(), creator)
                : null;
        return new ConcatTorrentResult(
                totalRows,
                totalRowGroups,
                sink.bytesWritten(),
                sink.sha256Hex(),
                encoded == null ? null : encoded.infoHash(),
                encoded == null ? null : encoded.metadata());
    }

    /**
     * Parse and merge one input file's {@code fqdb.trading_day_row_groups.v1} JSON array,
     * shifting its physical row-group indices by {@code rowGroupOffset}.
     */
    private static void mergeMinuteIndex(
            String raw,
            int inputRowGroups,
            int rowGroupOffset,
            TreeMap<String, List<Integer>> target) throws IOException {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("Empty trading-day row-group index metadata");
        }
        List<List<Object>> pairs = JSON.readValue(raw, MINUTE_INDEX_TYPE);
        if (pairs == null || pairs.isEmpty()) {
            throw new IllegalArgumentException("Invalid trading-day row-group index metadata");
        }
        boolean[] visited = new boolean[inputRowGroups];
        for (List<Object> pair : pairs) {
            if (pair == null || pair.size() != 2
                    || !(pair.get(0) instanceof String day)
                    || !(pair.get(1) instanceof List<?> rawGroups)
                    || rawGroups.isEmpty()) {
                throw new IllegalArgumentException("Malformed trading-day row-group index entry");
            }
            try {
                if (!LocalDate.parse(day).toString().equals(day)) {
                    throw new IllegalArgumentException("Invalid trading day in minute index: " + day);
                }
            } catch (DateTimeParseException bad) {
                throw new IllegalArgumentException("Invalid trading day in minute index: " + day, bad);
            }
            if (target.containsKey(day)) {
                throw new IllegalArgumentException("Overlapping trading day during concatenation: " + day);
            }
            List<Integer> shifted = new ArrayList<>(rawGroups.size());
            int prev = -1;
            for (Object item : rawGroups) {
                if (!(item instanceof Number n)) {
                    throw new IllegalArgumentException("Invalid row-group index in minute index");
                }
                int idx = n.intValue();
                if (idx <= prev || idx >= inputRowGroups || visited[idx]) {
                    throw new IllegalArgumentException("Invalid or duplicate row-group index in minute index");
                }
                visited[idx] = true;
                prev = idx;
                shifted.add(idx + rowGroupOffset);
            }
            target.put(day, shifted);
        }
        for (boolean seen : visited) {
            if (!seen) {
                throw new IllegalArgumentException("Minute trading-day index omits physical row groups");
            }
        }
    }

    private static String encodeMinuteIndex(TreeMap<String, List<Integer>> groups) throws IOException {
        List<List<Object>> pairs = new ArrayList<>(groups.size());
        for (var entry : groups.entrySet()) {
            pairs.add(List.of(entry.getKey(), entry.getValue()));
        }
        return JSON.writeValueAsString(pairs);
    }

    /**
     * Extract per-day row counts from a Parquet file's embedded {@code fqdb.trading_day_row_groups.v1}
     * footer metadata without decompressing any pages. Returns {@code null} when absent.
     */
    public static Map<String, Long> minuteIndexDayRows(ParquetMetadata footer) throws IOException {
        String raw = footer.getFileMetaData().getKeyValueMetaData().get(MINUTE_DAY_INDEX_KEY);
        if (raw == null || raw.isBlank()) return null;
        List<BlockMetaData> blocks = footer.getBlocks();
        TreeMap<String, List<Integer>> decoded = new TreeMap<>();
        mergeMinuteIndex(raw, blocks.size(), 0, decoded);
        Map<String, Long> result = new LinkedHashMap<>(decoded.size());
        for (var entry : decoded.entrySet()) {
            long count = 0L;
            for (int rg : entry.getValue()) {
                count += blocks.get(rg).getRowCount();
            }
            result.put(entry.getKey(), count);
        }
        return result;
    }

    private static final class DigestingOutputFile implements OutputFile {
        private final Path path;
        private final int pieceSize;
        private DigestingPositionOutputStream stream;

        DigestingOutputFile(Path path, int pieceSize) {
            this.path = path;
            this.pieceSize = pieceSize;
        }

        @Override
        public PositionOutputStream create(long blockSizeHint) throws IOException {
            stream = new DigestingPositionOutputStream(
                    FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE), pieceSize);
            return stream;
        }

        @Override
        public PositionOutputStream createOrOverwrite(long blockSizeHint) throws IOException {
            stream = new DigestingPositionOutputStream(
                    FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE),
                    pieceSize);
            return stream;
        }

        @Override
        public boolean supportsBlockSize() {
            return false;
        }

        @Override
        public long defaultBlockSize() {
            return DEFAULT_BLOCK_SIZE;
        }

        @Override
        public String getPath() {
            return path.getFileName().toString();
        }

        long bytesWritten() {
            return stream == null ? 0L : stream.bytesWritten();
        }

        String sha256Hex() {
            return stream == null ? "" : stream.sha256Hex();
        }

        SinglePassTorrentHash.EncodedTorrent finishTorrent(String fileName, String creator) {
            return stream == null ? null : stream.finishTorrent(fileName, creator);
        }

        void beginFooterCapture() throws IOException {
            if (stream != null) stream.beginFooterCapture();
        }
    }

    /**
     * Canonicalize every set/map-derived list in the Thrift Parquet footer so output bytes are
     * 100% independent of JVM {@code Enum.hashCode()} / {@code HashSet<Encoding>} iteration order,
     * OS, CPU architecture, and upstream parquet-mr build strings.
     */
    private static void canonicalizeFooter(FileMetaData fmd) {
        fmd.setCreated_by(CREATED_BY);
        if (fmd.getKey_value_metadata() != null && fmd.getKey_value_metadata().size() > 1) {
            var sorted = new ArrayList<>(fmd.getKey_value_metadata());
            sorted.sort(Comparator.comparing(KeyValue::getKey)
                    .thenComparing(kv -> Objects.toString(kv.getValue(), "")));
            fmd.setKey_value_metadata(sorted);
        }
        if (fmd.getRow_groups() == null) return;
        for (RowGroup rg : fmd.getRow_groups()) {
            if (rg.getColumns() == null) continue;
            for (ColumnChunk col : rg.getColumns()) {
                ColumnMetaData meta = col.getMeta_data();
                if (meta == null) continue;
                if (meta.getEncodings() != null && meta.getEncodings().size() > 1) {
                    var sortedEnc = new ArrayList<>(meta.getEncodings());
                    sortedEnc.sort(Comparator.comparingInt(Encoding::getValue));
                    meta.setEncodings(sortedEnc);
                }
                if (meta.getEncoding_stats() != null && meta.getEncoding_stats().size() > 1) {
                    var sortedStats = new ArrayList<>(meta.getEncoding_stats());
                    sortedStats.sort(Comparator
                            .comparingInt((PageEncodingStats s) -> s.getPage_type().getValue())
                            .thenComparingInt(s -> s.getEncoding().getValue())
                            .thenComparingInt(PageEncodingStats::getCount));
                    meta.setEncoding_stats(sortedStats);
                }
                if (meta.getKey_value_metadata() != null && meta.getKey_value_metadata().size() > 1) {
                    var sortedKv = new ArrayList<>(meta.getKey_value_metadata());
                    sortedKv.sort(Comparator.comparing(KeyValue::getKey)
                            .thenComparing(kv -> Objects.toString(kv.getValue(), "")));
                    meta.setKey_value_metadata(sortedKv);
                }
            }
        }
    }

    private static final class DigestingPositionOutputStream extends PositionOutputStream {
        private final FileChannel channel;
        private final byte[] buffer = new byte[BUFFER_SIZE];
        private final MessageDigest digest;
        private final SinglePassTorrentHash.PieceAccumulator pieces;
        private int buffered;
        private long pos;
        private long writtenBytes;
        private ByteArrayOutputStream footerCapture;
        private boolean closed;
        private String finishedDigest;

        DigestingPositionOutputStream(FileChannel channel, int pieceSize) {
            this.channel = channel;
            this.pieces = pieceSize > 0 ? new SinglePassTorrentHash.PieceAccumulator(pieceSize) : null;
            try {
                this.digest = MessageDigest.getInstance("SHA-256");
            } catch (NoSuchAlgorithmException impossible) {
                throw new IllegalStateException(impossible);
            }
        }

        void beginFooterCapture() throws IOException {
            flushBuffer();
            this.footerCapture = new ByteArrayOutputStream(65_536);
        }

        @Override
        public long getPos() {
            return pos;
        }

        @Override
        public void write(int b) throws IOException {
            if (footerCapture != null) {
                footerCapture.write(b);
                pos++;
                return;
            }
            writeDirect((byte) b);
        }

        @Override
        public void write(byte[] bytes, int off, int len) throws IOException {
            if (len == 0) return;
            if (footerCapture != null) {
                footerCapture.write(bytes, off, len);
                pos += len;
                return;
            }
            writeDirect(bytes, off, len);
        }

        private void writeDirect(byte value) throws IOException {
            if (buffered == buffer.length) flushBuffer();
            buffer[buffered++] = value;
            digest.update(value);
            if (pieces != null) pieces.update(value);
            pos++;
            writtenBytes++;
        }

        private void writeDirect(byte[] bytes, int off, int len) throws IOException {
            digest.update(bytes, off, len);
            if (pieces != null) pieces.update(bytes, off, len);
            pos += len;
            writtenBytes += len;
            if (len >= buffer.length) {
                flushBuffer();
                writeFully(ByteBuffer.wrap(bytes, off, len));
                return;
            }
            int remaining = buffer.length - buffered;
            if (len > remaining) {
                System.arraycopy(bytes, off, buffer, buffered, remaining);
                buffered += remaining;
                flushBuffer();
                int tail = len - remaining;
                System.arraycopy(bytes, off + remaining, buffer, 0, tail);
                buffered = tail;
            } else {
                System.arraycopy(bytes, off, buffer, buffered, len);
                buffered += len;
            }
        }

        @Override
        public void flush() throws IOException {
            if (footerCapture == null) {
                flushBuffer();
            }
        }

        @Override
        public void close() throws IOException {
            if (closed) return;
            closed = true;
            try {
                if (footerCapture != null) {
                    byte[] captured = footerCapture.toByteArray();
                    footerCapture = null;
                    if (captured.length < 8) {
                        throw new IOException("Truncated Parquet footer during concatenation");
                    }
                    int footerLen = ByteBuffer.wrap(captured, captured.length - 8, 4)
                            .order(ByteOrder.LITTLE_ENDIAN)
                            .getInt();
                    int footerStart = captured.length - 8 - footerLen;
                    if (footerLen <= 0 || footerStart < 0) {
                        throw new IOException("Malformed Parquet footer length during concatenation");
                    }
                    // Write any non-footer index bytes that preceded the footer verbatim (normally 0 bytes).
                    if (footerStart > 0) {
                        writeDirect(captured, 0, footerStart);
                    }
                    FileMetaData fmd = Util.readFileMetaData(
                            new ByteArrayInputStream(captured, footerStart, footerLen));
                    canonicalizeFooter(fmd);
                    var canonical = new ByteArrayOutputStream(footerLen);
                    Util.writeFileMetaData(fmd, canonical);
                    byte[] canonicalBytes = canonical.toByteArray();
                    writeDirect(canonicalBytes, 0, canonicalBytes.length);
                    byte[] lenBytes = ByteBuffer.allocate(4)
                            .order(ByteOrder.LITTLE_ENDIAN)
                            .putInt(canonicalBytes.length)
                            .array();
                    writeDirect(lenBytes, 0, 4);
                    writeDirect(PARQUET_MAGIC, 0, PARQUET_MAGIC.length);
                }
                flushBuffer();
            } finally {
                channel.close();
            }
            finishedDigest = HexFormat.of().formatHex(digest.digest());
        }

        private void flushBuffer() throws IOException {
            if (buffered == 0) return;
            writeFully(ByteBuffer.wrap(buffer, 0, buffered));
            buffered = 0;
        }

        private void writeFully(ByteBuffer src) throws IOException {
            while (src.hasRemaining()) {
                channel.write(src);
            }
        }

        long bytesWritten() {
            return writtenBytes;
        }

        String sha256Hex() {
            return finishedDigest != null ? finishedDigest : HexFormat.of().formatHex(digest.digest());
        }

        SinglePassTorrentHash.EncodedTorrent finishTorrent(String fileName, String creator) {
            return pieces == null ? null : pieces.finish(fileName, writtenBytes, creator);
        }
    }

    /**
     * Bulk-capable {@link SeekableInputStream} backed by {@link FileChannel}.
     * Avoids {@code LocalInputFile}'s missing {@code read(byte[], int, int)} override, which
     * otherwise falls back to single-byte syscalls in {@code ParquetFileWriter.appendRowGroups}.
     */
    private static final class ChannelSeekableInputStream extends SeekableInputStream {
        private final FileChannel channel;
        private final byte[] one = new byte[1];

        ChannelSeekableInputStream(Path path) throws IOException {
            this.channel = FileChannel.open(path, StandardOpenOption.READ);
        }

        @Override
        public long getPos() throws IOException {
            return channel.position();
        }

        @Override
        public void seek(long newPos) throws IOException {
            channel.position(newPos);
        }

        @Override
        public int read() throws IOException {
            int n = read(one, 0, 1);
            return n <= 0 ? -1 : (one[0] & 0xFF);
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (len == 0) return 0;
            return channel.read(ByteBuffer.wrap(b, off, len));
        }

        @Override
        public int read(ByteBuffer buf) throws IOException {
            return channel.read(buf);
        }

        @Override
        public void readFully(byte[] bytes) throws IOException {
            readFully(bytes, 0, bytes.length);
        }

        @Override
        public void readFully(byte[] bytes, int start, int len) throws IOException {
            readFully(ByteBuffer.wrap(bytes, start, len));
        }

        @Override
        public void readFully(ByteBuffer buf) throws IOException {
            while (buf.hasRemaining()) {
                int n = channel.read(buf);
                if (n < 0) throw new java.io.EOFException("Unexpected EOF while reading Parquet chunk");
            }
        }

        @Override
        public void close() throws IOException {
            channel.close();
        }
    }
}
