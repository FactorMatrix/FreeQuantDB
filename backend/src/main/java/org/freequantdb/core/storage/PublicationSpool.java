package org.freequantdb.core.storage;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.freequantdb.core.jobs.AsyncOperations;
import org.freequantdb.core.management.ManagementDomain;
import org.freequantdb.core.query.MinuteDayIndex;
import org.springframework.stereotype.Service;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Plan canonical Parquet groups from a day stream without moving rows over the control pipe. */
@Service
public class PublicationSpool implements ManagementDomain {
    private static final int PAGE_SIZE = 2048;
    private final AsyncOperations jobs;
    private final MinuteDayIndex minuteIndex;
    private final ObjectMapper mapper;
    private final ExecutorService writers = Executors.newFixedThreadPool(2);

    public PublicationSpool(AsyncOperations jobs, MinuteDayIndex minuteIndex, ObjectMapper mapper) {
        this.jobs = jobs;
        this.minuteIndex = minuteIndex;
        this.mapper = mapper;
    }

    @PreDestroy void close() { writers.shutdownNow(); }

    @Override public Set<String> operations() {
        return Set.of("spool.open", "spool.append_day", "spool.manifest", "spool.daily_manifest", "spool.parts");
    }

    @Override public Object handle(String operation, Map<String, Object> args) {
        if (operation.equals("spool.append_day") || operation.equals("spool.manifest")
                || operation.equals("spool.daily_manifest")) {
            return jobs.submit(writers, () -> result(operation, args));
        }
        return execute(operation, args);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> result(String operation, Map<String, Object> args) {
        return (Map<String, Object>) execute(operation, args);
    }

    private Object execute(String operation, Map<String, Object> args) {
        Path directory = Path.of((String) args.get("directory")).toAbsolutePath();
        Path index = directory.resolve("market-order.sqlite3");
        try {
            if (operation.equals("spool.daily_manifest")) return dailyManifest(directory, args);
            if (operation.equals("spool.open")) Files.createFile(index);
            if (!Files.isRegularFile(index)) throw new IOException("Publication spool is unavailable");
            try (var db = DriverManager.getConnection("jdbc:sqlite:" + index)) {
                return switch (operation) {
                    case "spool.open" -> initialize(db);
                    case "spool.append_day" -> append(db, directory, args);
                    case "spool.manifest" -> manifest(db, directory, args);
                    case "spool.parts" -> parts(db, (List<?>) args.get("after"));
                    default -> throw new IllegalArgumentException("Unknown publication spool operation");
                };
            }
        } catch (IOException | SQLException error) {
            throw new IllegalArgumentException("Publication spool failed: " + error.getMessage(), error);
        }
    }

    private static Map<String, Object> initialize(Connection db) throws SQLException {
        try (var statement = db.createStatement()) {
            statement.execute("PRAGMA journal_mode=OFF");
            statement.execute("CREATE TABLE days(source_day TEXT PRIMARY KEY, rows INTEGER NOT NULL,"
                    + " digest TEXT NOT NULL) WITHOUT ROWID");
            statement.execute("CREATE TABLE parts(instrument TEXT, source_day TEXT, first_key INTEGER,"
                    + " last_key INTEGER, row_offset INTEGER NOT NULL, rows INTEGER NOT NULL,"
                    + " PRIMARY KEY(instrument,source_day)) WITHOUT ROWID");
            statement.execute("CREATE INDEX parts_order ON parts(instrument,first_key,source_day)");
            statement.execute("CREATE INDEX parts_days ON parts(source_day,instrument)");
        }
        return Map.of();
    }

    private static Map<String, Object> append(Connection db, Path directory, Map<String, Object> args)
            throws IOException, SQLException {
        String day = (String) args.get("day");
        ZoneId timezone = ZoneId.of((String) args.get("timezone"));
        try (var statement = db.createStatement()) {
            statement.execute("PRAGMA journal_mode=OFF");
            statement.execute("PRAGMA synchronous=OFF");
            statement.execute("PRAGMA cache_size=-8192");
        }
        try (var current = db.prepareStatement("SELECT source_day FROM days WHERE source_day=?")) {
            current.setString(1, day);
            try (var existing = current.executeQuery()) {
                if (existing.next()) throw new IllegalArgumentException(
                        "Trading-day input repeated; merge batches before publishing");
            }
        }
        db.setAutoCommit(false);
        try (var insertDay = db.prepareStatement("INSERT INTO days VALUES(?,?,?)");
             var insertPart = db.prepareStatement("INSERT INTO parts VALUES(?,?,?,?,?,?)")) {
            var signed = scanDay(directory, day, timezone, (symbol, first, last, start, rows) -> {
                insertPart.setString(1, symbol);
                insertPart.setString(2, day);
                insertPart.setLong(3, first);
                insertPart.setLong(4, last);
                insertPart.setLong(5, start);
                insertPart.setLong(6, rows);
                insertPart.addBatch();
            });
            insertPart.executeBatch();
            insertDay.setString(1, day);
            insertDay.setLong(2, signed.rows());
            insertDay.setString(3, signed.digest());
            insertDay.executeUpdate();
            db.commit();
        }
        return Map.of();
    }

    private record SignedDay(long rows, String digest) {}

    @FunctionalInterface private interface PartWriter {
        void write(String symbol, long first, long last, long start, long rows) throws SQLException;
    }

    private static SignedDay scanDay(Path directory, String day, ZoneId minuteTimezone, PartWriter writer)
            throws IOException, SQLException {
        if (!LocalDate.parse(day).toString().equals(day)) throw new IllegalArgumentException("Invalid trading day");
        MessageDigest checksum = sha256();
        var arrow = directory.resolve("day-" + day + ".arrow");
        try (var input = new DigestInputStream(new BufferedInputStream(Files.newInputStream(arrow)), checksum);
             var memory = new RootAllocator();
             var reader = new ArrowStreamReader(input, memory)) {
            var scan = new DayParts(day, minuteTimezone, writer);
            while (reader.loadNextBatch()) {
                var frame = reader.getVectorSchemaRoot();
                if (!(frame.getVector("instrument") instanceof VarCharVector symbols))
                    throw new IOException("Publication day has no market instrument column");
                var values = minuteTimezone == null ? null : frame.getVector("datetime");
                if (minuteTimezone != null && !(values instanceof TimeStampMicroTZVector))
                    throw new IOException("Publication day has no minute timestamp column");
                var stamps = (TimeStampMicroTZVector) values;
                for (int i = 0; i < frame.getRowCount(); i++) {
                    if (symbols.isNull(i) || (stamps != null && stamps.isNull(i)))
                        throw new IOException("Publication day contains missing instrument or time keys");
                    scan.accept(symbols, i, stamps == null ? 0 : stamps.get(i));
                }
            }
            if (input.read() != -1) throw new IOException("Unexpected trailing publication day bytes");
            return new SignedDay(scan.finish(), HexFormat.of().formatHex(checksum.digest()));
        }
    }

    private static final class DayParts {
        final String day;
        final ZoneId minuteTimezone;
        final PartWriter writer;
        private byte[] key;
        private String symbol;
        private long first, last, start, rows;

        DayParts(String day, ZoneId minuteTimezone, PartWriter writer) {
            this.day = day;
            this.minuteTimezone = minuteTimezone;
            this.writer = writer;
        }

        void accept(VarCharVector symbols, int row, long stamp) throws SQLException {
            if (!sameSymbol(symbols, row)) {
                if (symbol != null) finishPart();
                key = symbols.get(row);
                symbol = new String(key, StandardCharsets.UTF_8);
                if (symbol.isEmpty()) throw new IllegalArgumentException("Publication day contains an empty instrument");
                first = stamp;
                start = rows;
            } else if (minuteTimezone != null && stamp <= last) {
                if (stamp == last) throw duplicate(symbol, stamp, day, minuteTimezone);
                throw new IllegalArgumentException("Minute publication timestamps must be sorted within one trading day");
            }
            last = stamp;
            rows++;
        }

        private boolean sameSymbol(VarCharVector symbols, int row) {
            if (key == null) return false;
            int start = symbols.getStartOffset(row), end = symbols.getEndOffset(row);
            if (end - start != key.length) return false;
            var data = symbols.getDataBuffer();
            for (int i = 0; i < key.length; i++) {
                if (data.getByte(start + i) != key[i]) return false;
            }
            return true;
        }

        private void finishPart() throws SQLException {
            writer.write(symbol, first, last, start, rows - start);
        }

        long finish() throws SQLException {
            if (symbol == null) throw new IllegalArgumentException("No market records to publish");
            finishPart();
            return rows;
        }
    }

    private Map<String, Object> dailyManifest(Path directory, Map<String, Object> args)
            throws SQLException, IOException {
        int groupRows = groupRows(args);
        var digests = new LinkedHashMap<String, Object>();
        var groups = new LinkedHashMap<String, List<Integer>>();
        var counts = new LinkedHashMap<String, Map<String, Long>>();
        var symbols = new TreeSet<String>();
        long total = 0;
        int index = 0;
        String previous = null;
        for (Object value : (List<?>) args.get("days")) {
            String day = (String) value;
            if (previous != null && day.compareTo(previous) <= 0) throw new IllegalArgumentException(
                    "Daily input must contain each trading day once in date order");
            var dayCounts = new LinkedHashMap<String, Long>();
            var source = scanDay(directory, day, null, (symbol, first, last, start, rows) -> {
                if (dayCounts.putIfAbsent(symbol, rows) != null) throw new IllegalArgumentException(
                        "Daily publication instruments must be sorted within one trading day");
                symbols.add(symbol);
            });
            digests.put(day, source.digest());
            var indexes = new ArrayList<Integer>();
            index = addGroups(indexes, index, source.rows(), groupRows);
            groups.put(day, indexes);
            counts.put(day, dayCounts);
            total += source.rows();
            previous = day;
        }
        if (total == 0) throw new IllegalArgumentException("No market records to publish");
        return writeManifest(directory, Map.of("digests", digests, "groups", groups, "counts", counts,
                "rows", total, "symbols", symbols));
    }

    private Map<String, Object> manifest(Connection db, Path directory, Map<String, Object> args)
            throws SQLException, IOException {
        int groupRows = groupRows(args);
        var digests = new LinkedHashMap<String, Object>();
        var groups = new LinkedHashMap<String, List<Integer>>();
        var counts = new LinkedHashMap<String, Map<String, Long>>();
        long total = 0;
        int index = 0;
        try (var statement = db.createStatement();
             var rows = statement.executeQuery("SELECT source_day,digest,rows FROM days ORDER BY source_day")) {
            while (rows.next()) {
                String day = rows.getString(1);
                digests.put(day, rows.getString(2));
                var indexes = new ArrayList<Integer>();
                groups.put(day, indexes);
                counts.put(day, new LinkedHashMap<>());
                long size = rows.getLong(3);
                total += size;
            }
        }
        if (total == 0) throw new IllegalArgumentException("No market records to publish");
        var symbols = new TreeSet<String>();
        var overlaps = new TreeSet<String>();
        String previous = null;
        long last = Long.MIN_VALUE;
        try (var statement = db.createStatement();
             var rows = statement.executeQuery("SELECT source_day,instrument,rows,first_key,last_key"
                     + " FROM parts ORDER BY instrument,first_key,source_day")) {
            while (rows.next()) {
                String day = rows.getString(1), symbol = rows.getString(2);
                long size = rows.getLong(3);
                counts.get(day).put(symbol, size);
                symbols.add(symbol);
                index = addGroups(groups.get(day), index, size, groupRows);
                if (!symbol.equals(previous)) {
                    previous = symbol;
                    last = rows.getLong(5);
                } else {
                    if (rows.getLong(4) <= last) overlaps.add(symbol);
                    last = Math.max(last, rows.getLong(5));
                }
            }
        }
        if (!overlaps.isEmpty()) rejectOverlaps(db, directory, overlaps, ZoneId.of((String) args.get("timezone")));
        return writeManifest(directory, Map.of("digests", digests, "rows", total, "groups", groups,
                "counts", counts, "symbols", symbols,
                "minute_index", minuteIndex.handle("minute_index.encode", Map.of("groups", groups))));
    }

    private Map<String, Object> writeManifest(Path directory, Map<String, Object> result) throws IOException {
        // A year of row groups and per-instrument daily counts may exceed the size
        // of every other management response combined. Keep it in caller staging.
        try (var output = Files.newOutputStream(directory.resolve("publication-manifest.json"),
                StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            mapper.writeValue(output, result);
        }
        return Map.of();
    }

    private static int groupRows(Map<String, Object> args) {
        if (!(args.get("rows_per_group") instanceof Integer value) || value <= 0)
            throw new IllegalArgumentException("Invalid Parquet row group size");
        return value;
    }

    private static int addGroups(List<Integer> groups, int index, long rows, int groupRows) {
        long count = (rows + groupRows - 1) / groupRows;
        for (int i = 0; i < count; i++) groups.add(index++);
        return index;
    }

    private static void rejectOverlaps(Connection db, Path directory, Set<String> overlaps, ZoneId timezone)
            throws SQLException, IOException {
        // The common case never writes or indexes individual minute keys. Read exact
        // keys only for conflicting ranges, so the diagnostic can distinguish duplicates.
        try (var pairs = db.prepareStatement("""
                SELECT a.source_day,a.row_offset,a.rows,b.source_day,b.row_offset,b.rows
                FROM parts AS a JOIN parts AS b ON a.instrument=b.instrument AND a.source_day<b.source_day
                WHERE a.instrument=? AND a.first_key<=b.last_key AND b.first_key<=a.last_key
                """)) {
            for (String symbol : overlaps) {
                pairs.setString(1, symbol);
                var keys = new HashMap<String, long[]>();
                try (var result = pairs.executeQuery()) {
                    while (result.next()) {
                        var a = partKeys(directory, keys, result.getString(1), result.getLong(2), result.getInt(3));
                        String day = result.getString(4);
                        var b = partKeys(directory, keys, day, result.getLong(5), result.getInt(6));
                        for (int left = 0, right = 0; left < a.length && right < b.length;) {
                            if (a[left] == b[right]) throw duplicate(symbol, a[left], day, timezone);
                            if (a[left] < b[right]) left++;
                            else right++;
                        }
                    }
                }
            }
        }
        throw new IllegalArgumentException("Interleaving trading-day time ranges for instrument "
                + overlaps.iterator().next() + "; verify source trading-date assignments");
    }

    private static long[] partKeys(Path directory, Map<String, long[]> cached, String day, long start, int count)
            throws IOException {
        long[] known = cached.get(day);
        if (known != null) return known;
        var result = new long[count];
        int copied = 0;
        long offset = 0;
        try (var input = Files.newInputStream(directory.resolve("day-" + day + ".arrow"));
             var memory = new RootAllocator();
             var reader = new ArrowStreamReader(input, memory)) {
            while (copied < count && reader.loadNextBatch()) {
                var frame = reader.getVectorSchemaRoot();
                var time = (TimeStampMicroTZVector) frame.getVector("datetime");
                int first = (int) Math.min(frame.getRowCount(), Math.max(0, start - offset));
                int last = (int) Math.max(0, Math.min(frame.getRowCount(), start + count - offset));
                for (int i = first; i < last; i++) result[copied++] = time.get(i);
                offset += frame.getRowCount();
            }
        }
        if (copied != count) throw new IOException("Incomplete minute publication keys");
        cached.put(day, result);
        return result;
    }

    private static IllegalArgumentException duplicate(String symbol, long stamp, String day, ZoneId timezone) {
        var instant = Instant.ofEpochSecond(Math.floorDiv(stamp, 1_000_000),
                Math.floorMod(stamp, 1_000_000) * 1_000L);
        return new IllegalArgumentException("Conflicting trading-date proof for duplicate primary key: "
                + symbol + ", datetime=" + instant.atZone(timezone).toOffsetDateTime() + ", trading_date=" + day);
    }

    private static List<List<Object>> parts(Connection db, List<?> after) throws SQLException {
        String where = after == null ? "" : " WHERE (instrument,first_key,source_day) > (?,?,?)";
        String sql = "SELECT instrument,first_key,source_day,row_offset,rows FROM parts"
                + where + " ORDER BY instrument,first_key,source_day LIMIT " + PAGE_SIZE;
        List<List<Object>> result = new ArrayList<>();
        try (var statement = db.prepareStatement(sql)) {
            if (after != null) {
                statement.setString(1, (String) after.get(0));
                statement.setLong(2, ((Number) after.get(1)).longValue());
                statement.setString(3, (String) after.get(2));
            }
            try (var rows = statement.executeQuery()) {
                while (rows.next()) result.add(List.of(rows.getString(1), rows.getLong(2), rows.getString(3),
                        rows.getLong(4), rows.getLong(5)));
            }
        }
        return result;
    }

    private static MessageDigest sha256() {
        try { return MessageDigest.getInstance("SHA-256"); }
        catch (NoSuchAlgorithmException error) { throw new IllegalStateException(error); }
    }
}
