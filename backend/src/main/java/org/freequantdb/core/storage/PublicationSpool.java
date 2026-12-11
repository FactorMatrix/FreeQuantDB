package org.freequantdb.core.storage;

import jakarta.annotation.PreDestroy;
import org.freequantdb.core.jobs.AsyncOperations;
import org.freequantdb.core.management.ManagementDomain;
import org.springframework.stereotype.Service;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;

/** Index minute publication parts without sending row payloads through the control pipe. */
@Service
public class PublicationSpool implements ManagementDomain {
    private static final int KEY_BATCH = 4096;
    private static final int PAGE_SIZE = 2048;
    private final AsyncOperations jobs;
    private final java.util.concurrent.ExecutorService writers = Executors.newFixedThreadPool(2);

    public PublicationSpool(AsyncOperations jobs) { this.jobs = jobs; }

    @PreDestroy void close() { writers.shutdownNow(); }

    @Override public Set<String> operations() {
        return Set.of("spool.open", "spool.append", "spool.check", "spool.parts");
    }

    @Override public Object handle(String operation, Map<String, Object> args) {
        if (operation.equals("spool.append") || operation.equals("spool.check")) {
            return jobs.submit(writers, () -> Map.of("ok", execute(operation, args)));
        }
        return execute(operation, args);
    }

    private static Object execute(String operation, Map<String, Object> args) {
        Path directory = Path.of((String) args.get("directory")).toAbsolutePath();
        Path index = directory.resolve("market-order.sqlite3");
        try {
            if (operation.equals("spool.open")) Files.createFile(index);
            if (!Files.isRegularFile(index)) throw new IOException("Publication spool is unavailable");
            try (var db = DriverManager.getConnection("jdbc:sqlite:" + index)) {
                return switch (operation) {
                    case "spool.open" -> initialize(db);
                    case "spool.append" -> append(db, directory.resolve("market-keys"), args);
                    case "spool.check" -> check(db);
                    case "spool.parts" -> parts(db, (List<?>) args.get("after"));
                    default -> throw new IllegalArgumentException("Unknown publication spool operation");
                };
            }
        } catch (IOException | SQLException error) {
            throw new IllegalArgumentException("Publication spool failed: " + error.getMessage(), error);
        }
    }

    private static boolean initialize(Connection db) throws SQLException {
        try (var statement = db.createStatement()) {
            statement.execute("PRAGMA journal_mode=OFF");
            statement.execute("CREATE TABLE parts(instrument TEXT, source_day TEXT, first_key INTEGER,"
                    + " last_key INTEGER, payload_offset INTEGER NOT NULL, payload_size INTEGER NOT NULL,"
                    + " nrows INTEGER NOT NULL, PRIMARY KEY(instrument,source_day)) WITHOUT ROWID");
            statement.execute("CREATE INDEX parts_order ON parts(instrument,first_key,source_day)");
            statement.execute("CREATE TABLE unique_keys(instrument TEXT, stamp INTEGER,"
                    + " PRIMARY KEY(instrument,stamp)) WITHOUT ROWID");
        }
        return true;
    }

    private static boolean append(Connection db, Path keysPath, Map<String, Object> args)
            throws IOException, SQLException {
        String day = (String) args.get("day");
        ZoneId timezone = ZoneId.of((String) args.get("timezone"));
        try (var statement = db.createStatement()) {
            statement.execute("PRAGMA journal_mode=OFF");
            statement.execute("PRAGMA synchronous=OFF");
            statement.execute("PRAGMA cache_size=-8192");
        }
        db.setAutoCommit(false);
        try (var keys = FileChannel.open(keysPath);
             var insertKey = db.prepareStatement("INSERT OR IGNORE INTO unique_keys VALUES(?,?)");
             var insertPart = db.prepareStatement("INSERT INTO parts VALUES(?,?,?,?,?,?,?)")) {
            var buffer = ByteBuffer.allocate(KEY_BATCH * Long.BYTES).order(ByteOrder.LITTLE_ENDIAN);
            long position = 0;
            for (Object value : (List<?>) args.get("parts")) {
                List<?> part = (List<?>) value;
                String instrument = (String) part.get(0);
                int count = ((Number) part.get(1)).intValue();
                long first = 0, last = 0;
                if (count <= 0) throw new IllegalArgumentException("Empty minute publication part");
                for (int offset = 0; offset < count;) {
                    int n = Math.min(count - offset, KEY_BATCH);
                    buffer.clear().limit(n * Long.BYTES);
                    while (buffer.hasRemaining()) {
                        int read = keys.read(buffer, position);
                        if (read < 0) throw new EOFException("Incomplete minute publication keys");
                        position += read;
                    }
                    buffer.flip();
                    if (offset == 0) first = buffer.getLong(0);
                    for (int i = 0; i < n; i++) {
                        last = buffer.getLong();
                        insertKey.setString(1, instrument);
                        insertKey.setLong(2, last);
                        insertKey.addBatch();
                    }
                    int[] inserted = insertKey.executeBatch();
                    for (int i = 0; i < inserted.length; i++) {
                        if (inserted[i] == 0) {
                            long stamp = buffer.getLong(i * Long.BYTES);
                            var instant = Instant.ofEpochSecond(Math.floorDiv(stamp, 1_000_000),
                                    Math.floorMod(stamp, 1_000_000) * 1_000L);
                            throw new IllegalArgumentException("Conflicting trading-date proof for duplicate primary key: "
                                    + instrument + ", datetime=" + instant.atZone(timezone).toOffsetDateTime()
                                    + ", trading_date=" + day);
                        }
                    }
                    offset += n;
                }
                insertPart.setString(1, instrument);
                insertPart.setString(2, day);
                insertPart.setLong(3, first);
                insertPart.setLong(4, last);
                insertPart.setLong(5, ((Number) part.get(2)).longValue());
                insertPart.setLong(6, ((Number) part.get(3)).longValue());
                insertPart.setInt(7, count);
                insertPart.addBatch();
            }
            if (position != keys.size()) throw new IOException("Unexpected trailing minute publication keys");
            insertPart.executeBatch();
            db.commit();
        }
        return true;
    }

    private static boolean check(Connection db) throws SQLException {
        try (var statement = db.createStatement(); var rows = statement.executeQuery("""
                SELECT instrument FROM (
                    SELECT instrument,first_key,LAG(last_key) OVER (PARTITION BY instrument
                        ORDER BY first_key,source_day) AS preceding_key FROM parts
                ) WHERE first_key <= preceding_key LIMIT 1
                """)) {
            if (rows.next()) throw new IllegalArgumentException("Interleaving trading-day time ranges for instrument "
                    + rows.getString(1) + "; verify source trading-date assignments");
        }
        return true;
    }

    private static List<List<Object>> parts(Connection db, List<?> after) throws SQLException {
        String where = after == null ? "" : " WHERE (instrument,first_key,source_day) > (?,?,?)";
        String sql = "SELECT instrument,first_key,source_day,payload_offset,payload_size,nrows FROM parts"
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
                        rows.getLong(4), rows.getLong(5), rows.getInt(6)));
            }
        }
        return result;
    }
}
