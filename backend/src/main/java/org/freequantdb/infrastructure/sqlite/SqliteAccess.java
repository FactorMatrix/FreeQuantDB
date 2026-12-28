package org.freequantdb.infrastructure.sqlite;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.sqlite.SQLiteConfig;
import org.freequantdb.common.StorageException;
import org.sqlite.SQLiteOpenMode;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.io.IOException;
import java.util.List;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/** Run one bounded transaction against an existing data-root database. */
public final class SqliteAccess {
    private static final DateTimeFormatter TIMESTAMP = DateTimeFormatter
            .ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS'+00:00'").withZone(ZoneOffset.UTC);
    private SqliteAccess() {}

    public static String now() { return timestamp(Instant.now()); }
    public static String timestamp(Instant instant) { return TIMESTAMP.format(instant); }

    @FunctionalInterface
    public interface Operation<T> {
        T run(Connection connection) throws SQLException, JsonProcessingException;
    }

    public static Object initialize(Object filename) {
        if (!(filename instanceof String name) || name.isEmpty())
            throw new IllegalArgumentException("Invalid database path");
        Path path = Path.of(name).toAbsolutePath();
        try {
            Files.createDirectories(path.getParent());
        } catch (IOException error) {
            throw new StorageException(error);
        }
        SQLiteConfig config = new SQLiteConfig();
        config.setBusyTimeout(30_000);
        try (var connection = DriverManager.getConnection("jdbc:sqlite:" + path, config.toProperties());
                var statement = connection.createStatement()) {
            for (String sql : List.of(
                    "PRAGMA journal_mode=WAL",
                    "CREATE TABLE IF NOT EXISTS dataset_patterns(id TEXT PRIMARY KEY, rules TEXT NOT NULL)",
                    "CREATE TABLE IF NOT EXISTS datasets(id TEXT PRIMARY KEY, body TEXT NOT NULL)",
                    "CREATE TABLE IF NOT EXISTS entries(hash TEXT PRIMARY KEY, dataset TEXT, frequency TEXT, "
                            + "day TEXT, version INTEGER, body TEXT NOT NULL, scope TEXT, UNIQUE(dataset,frequency,day,version))",
                    "CREATE TABLE IF NOT EXISTS active(dataset TEXT,frequency TEXT,day TEXT,hash TEXT,"
                            + "verified_at TEXT,mtime_ns INTEGER,size INTEGER,scope TEXT,PRIMARY KEY(dataset,frequency,day))",
                    "CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY,body TEXT NOT NULL,status TEXT,"
                            + "reason TEXT,progress REAL DEFAULT 0,attempts INTEGER DEFAULT 0,"
                            + "updated_at TEXT,next_retry REAL DEFAULT 0,metrics TEXT DEFAULT '{}')",
                    "CREATE TABLE IF NOT EXISTS hidden_task_history(id TEXT PRIMARY KEY)",
                    "CREATE INDEX IF NOT EXISTS active_hash ON active(hash)",
                    "CREATE INDEX IF NOT EXISTS tasks_updated_id ON tasks(updated_at DESC,id)",
                    "CREATE INDEX IF NOT EXISTS tasks_retry ON tasks(status,next_retry)",
                    "CREATE INDEX IF NOT EXISTS tasks_status_id ON tasks(status,id)",
                    "CREATE TABLE IF NOT EXISTS reports(id INTEGER PRIMARY KEY,created_at TEXT,body TEXT)",
                    "CREATE TABLE IF NOT EXISTS local_removals(id TEXT PRIMARY KEY)",
                    "CREATE TABLE IF NOT EXISTS verified_versions(hash TEXT PRIMARY KEY,"
                            + "verified_at TEXT,mtime_ns INTEGER,size INTEGER)",
                    "CREATE TABLE IF NOT EXISTS bt_verified_versions(hash TEXT PRIMARY KEY)",
                    "CREATE TABLE IF NOT EXISTS subscriptions(id TEXT PRIMARY KEY,body TEXT,next_run REAL DEFAULT 0)",
                    "CREATE TABLE IF NOT EXISTS subscription_packages(id TEXT PRIMARY KEY,body TEXT NOT NULL)")) {
                statement.execute(sql);
            }
            ensureScopeColumns(statement);
            return true;
        } catch (SQLException error) {
            throw new StorageException(error);
        }
    }

    /**
     * Idempotently add and backfill the {@code scope} column on existing v6 databases so
     * arbitrary-depth datasets coexist cleanly with legacy {@code (dataset, frequency)} rows.
     */
    private static void ensureScopeColumns(java.sql.Statement statement) throws SQLException {
        for (String table : List.of("entries", "active")) {
            boolean hasScope = false;
            try (var info = statement.executeQuery("PRAGMA table_info(" + table + ")")) {
                while (info.next()) {
                    if ("scope".equals(info.getString("name"))) {
                        hasScope = true;
                        break;
                    }
                }
            }
            if (!hasScope) {
                statement.execute("ALTER TABLE " + table + " ADD COLUMN scope TEXT");
            }
            statement.execute(
                    "UPDATE " + table + " SET scope = CASE "
                            + "WHEN frequency IS NULL OR frequency = '' THEN dataset "
                            + "ELSE dataset || '/' || frequency END "
                            + "WHERE scope IS NULL OR scope = ''");
            if ("entries".equals(table)) {
                statement.execute(
                        "UPDATE entries SET body = json_set(body, '$.scope', scope) "
                                + "WHERE scope IS NOT NULL AND scope != '' "
                                + "AND (json_extract(body, '$.scope') IS NULL OR json_extract(body, '$.scope') = '')");
            }
            statement.execute(
                    "CREATE INDEX IF NOT EXISTS " + table + "_scope ON " + table + "(scope, day)");
        }
        boolean hasVerifiedSha = false;
        try (var info = statement.executeQuery("PRAGMA table_info(verified_versions)")) {
            while (info.next()) {
                if ("sha256".equals(info.getString("name"))) {
                    hasVerifiedSha = true;
                    break;
                }
            }
        }
        if (!hasVerifiedSha) {
            statement.execute("ALTER TABLE verified_versions ADD COLUMN sha256 TEXT");
        }
    }

    public static <T> T transaction(Object filename, boolean readOnly, Operation<T> operation) {
        if (!(filename instanceof String name) || name.isEmpty())
            throw new IllegalArgumentException("Invalid database path");
        Path path = Path.of(name).toAbsolutePath().normalize();
        if (!Files.isRegularFile(path)) throw new StorageException(new IOException("Database is unavailable"));
        try (var lease = ResidentConnections.borrow(path,readOnly)) {
            lease.connection.setAutoCommit(false);
            T result = operation.run(lease.connection);
            lease.commit();
            return result;
        } catch (SQLException | JsonProcessingException error) {
            throw new StorageException(error);
        }
    }

    static Connection connect(Path path, boolean readOnly) throws SQLException {
        SQLiteConfig config = new SQLiteConfig();
        config.setReadOnly(readOnly);
        config.resetOpenMode(SQLiteOpenMode.CREATE);
        config.setBusyTimeout(30_000);
        config.setSynchronous(SQLiteConfig.SynchronousMode.NORMAL);
        config.setCacheSize(-8192);
        config.setTempStore(SQLiteConfig.TempStore.MEMORY);
        if (!readOnly) config.setTransactionMode(SQLiteConfig.TransactionMode.IMMEDIATE);
        return DriverManager.getConnection("jdbc:sqlite:" + path, config.toProperties());
    }
}
