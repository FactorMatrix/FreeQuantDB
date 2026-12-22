package org.freequantdb.modules.workbench.service;

import org.freequantdb.modules.catalog.service.CatalogPresentation;

import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import java.io.IOException;
import java.io.OutputStream;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.regex.Pattern;

/** A recoverable cache of published package rows only. Live evidence stays in memory. */
final class CalendarCache {
    private static final String DIRECTORY = ".state/cache/calendars";
    private static final int VERSION = 1;
    private static final int MAX_FILES = 16;
    private static final long MAX_BYTES = 32L * 1024 * 1024;
    private static final long MAX_FILE = 12L * 1024 * 1024;
    private static final LinkOption NOFOLLOW = LinkOption.NOFOLLOW_LINKS;
    private static final Pattern CACHE_NAME = Pattern.compile("[0-9a-f]{64}\\.json");
    private static final Pattern IDENTITY = Pattern.compile("[0-9a-f]{40}");
    private static final List<String> STATS = List.of("rows", "data_days", "size_bytes");
    private static final Set<String> PUBLISHED = Set.of("start_date", "end_date", "rows", "instruments",
            "data_days", "trading_days", "size_bytes", "daily_rows", "row_date_runs", "row_date_order", "magnet", "sha256", "rollup", "scope", "dataset",
            "market", "asset", "data_type", "frequency", "path", "period", "period_kind", "file", "data_file",
            "info_hash", "magnet_status", "magnet_error", "local_status", "status");
    private static final TypeReference<List<Map<String, Object>>> ROWS = new TypeReference<>() {};
    private final ObjectMapper json;
    private final ObjectReader rowsReader;

    CalendarCache(ObjectMapper mapper) {
        json = mapper.copy();
        json.enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
        json.disable(JsonGenerator.Feature.AUTO_CLOSE_TARGET);
        json.getFactory().setStreamReadConstraints(StreamReadConstraints.builder()
                .maxDocumentLength(MAX_FILE).maxNestingDepth(12).build());
        rowsReader = json.readerFor(ROWS).without(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    }

    List<Map<String, Object>> read(Path root, String scope, String fingerprint) {
        try {
            var file = LocalFileEvidence.checked(root, cacheFile(scope));
            var attributes = Files.readAttributes(file, BasicFileAttributes.class, NOFOLLOW);
            if (!attributes.isRegularFile() || attributes.size() > MAX_FILE) return null;
            try (var input = Files.newInputStream(file, NOFOLLOW);
                 var parser = json.getFactory().createParser(input)) {
                if (parser.nextToken() != JsonToken.START_OBJECT
                        || !"version".equals(parser.nextFieldName()) || parser.nextIntValue(-1) != VERSION
                        || !"fingerprint".equals(parser.nextFieldName()) || !fingerprint.equals(parser.nextTextValue())
                        || !"rows".equals(parser.nextFieldName()) || parser.nextToken() != JsonToken.START_ARRAY) return null;
                List<Map<String, Object>> rows = rowsReader.readValue(parser);
                if (parser.nextToken() != JsonToken.END_OBJECT || parser.nextToken() != null) return null;
                var identity = CatalogManifest.identity(scope);
                if (rows.stream().anyMatch(row -> !valid(row, scope, identity))) return null;
                return List.copyOf(rows);
            }
        } catch (IOException | IllegalArgumentException | SecurityException failure) {
            return null;
        }
    }

    synchronized void write(Path root, String scope, String fingerprint, List<Map<String, Object>> rows) {
        try {
            var identity = CatalogManifest.identity(scope);
            if (rows.stream().anyMatch(row -> !valid(row, scope, identity))) return;
            for (String relative : List.of(".state", ".state/cache", DIRECTORY)) {
                var directory = LocalFileEvidence.checked(root, relative);
                try { Files.createDirectory(directory); }
                catch (FileAlreadyExistsException exists) {
                    if (!Files.isDirectory(directory, NOFOLLOW)) return;
                }
            }
            var file = LocalFileEvidence.checked(root, cacheFile(scope));
            FileOperations.writeAtomic(file, false, output -> {
                try (var writer = json.getFactory().createGenerator(new LimitedOutput(output))) {
                    writer.writeStartObject();
                    writer.writeNumberField("version", VERSION);
                    writer.writeStringField("fingerprint", fingerprint);
                    writer.writeObjectField("rows", rows);
                    writer.writeEndObject();
                }
            });
            prune(LocalFileEvidence.checked(root, DIRECTORY), file);
        } catch (IOException | IllegalArgumentException | SecurityException | DirectoryIteratorException failure) {
            // Losing a cache entry only causes the catalog worker to read the descriptors again.
        }
    }

    private static boolean valid(Map<String, Object> row, String scope, Map<String, Object> identity) {
        if (row == null || !PUBLISHED.containsAll(row.keySet()) || !"missing".equals(row.get("local_status"))
                || !row.entrySet().containsAll(identity.entrySet()) || !CatalogPresentation.status(row).equals(row.get("status"))) return false;
        String file = CatalogManifest.filePath(scope, row.get("period"));
        String kind = switch (((String) row.get("period")).length()) {
            case 4 -> "year";
            case 6 -> "month";
            default -> "day";
        };
        if (!(file + ".json").equals(row.get("path")) || !("data/" + file).equals(row.get("file"))
                || !row.get("file").equals(row.get("data_file")) || !kind.equals(row.get("period_kind"))) return false;
        var start = CatalogManifest.date(row.get("start_date"));
        var end = CatalogManifest.date(row.get("end_date"));
        if (start == null || end == null || start.isAfter(end) || !STATS.stream().allMatch(key -> integer(row.get(key), 1))
                || (row.containsKey("instruments") && row.get("instruments") != null && !integer(row.get("instruments"), 1))
                || !(row.get("daily_rows") instanceof Map<?, ?> daily) || daily.isEmpty() || daily.size() > 366
                || !daily.entrySet().stream().allMatch(day -> day.getKey() instanceof String date
                        && date.length() == 10 && integer(day.getValue(), 0))) return false;
        if (row.containsKey("row_date_order") && row.get("row_date_order") != null
                && !org.freequantdb.modules.catalog.model.ArchiveRowIndex.ROW_DATE_ORDER_DAILY_ROWS.equals(row.get("row_date_order"))) return false;
        var hash = row.get("info_hash");
        return switch (String.valueOf(row.get("magnet_status"))) {
            case "available" -> hash instanceof String text && IDENTITY.matcher(text).matches();
            case "missing", "invalid" -> hash == null;
            default -> false;
        };
    }

    private static boolean integer(Object value, int minimum) {
        if (value instanceof BigInteger big) return big.compareTo(BigInteger.valueOf(minimum)) >= 0;
        return (value instanceof Integer || value instanceof Long) && ((Number) value).longValue() >= minimum;
    }

    private static String cacheFile(String scope) {
        try {
            byte[] key = MessageDigest.getInstance("SHA-256").digest(scope.getBytes(StandardCharsets.UTF_8));
            return DIRECTORY + "/" + HexFormat.of().formatHex(key) + ".json";
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    private record Entry(Path path, long size, FileTime modified) {}

    private static void prune(Path directory, Path written) throws IOException {
        var kept = new PriorityQueue<Entry>(Comparator.comparing((Entry entry) -> entry.path().equals(written))
                .thenComparing(Entry::modified));
        long bytes = 0;
        try (var entries = Files.newDirectoryStream(directory, path -> CACHE_NAME.matcher(path.getFileName().toString()).matches())) {
            for (var path : entries) {
                var attributes = Files.readAttributes(path, BasicFileAttributes.class, NOFOLLOW);
                if (!attributes.isRegularFile()) continue;
                if (attributes.size() > MAX_FILE) {
                    Files.deleteIfExists(path);
                    continue;
                }
                kept.add(new Entry(path, attributes.size(), attributes.lastModifiedTime()));
                bytes += attributes.size();
                while (kept.size() > MAX_FILES || bytes > MAX_BYTES) {
                    var oldest = kept.remove();
                    Files.deleteIfExists(oldest.path());
                    bytes -= oldest.size();
                }
            }
        }
    }

    private static final class LimitedOutput extends OutputStream {
        private final OutputStream target;
        private long remaining = MAX_FILE;

        LimitedOutput(OutputStream target) { this.target = target; }

        @Override public void write(int value) throws IOException {
            reserve(1);
            target.write(value);
        }

        @Override public void write(byte[] bytes, int offset, int length) throws IOException {
            reserve(length);
            target.write(bytes, offset, length);
        }

        private void reserve(int length) throws IOException {
            if (length > remaining) throw new IOException("Calendar snapshot exceeds its cache budget");
            remaining -= length;
        }
    }
}
