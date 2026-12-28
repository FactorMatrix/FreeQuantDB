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
                    "CREATE TABLE IF NOT EXISTS entries(hash TEXT PRIMARY KEY, scope TEXT NOT NULL, "
                            + "day TEXT NOT NULL, version INTEGER NOT NULL, body TEXT NOT NULL, UNIQUE(scope,day,version))",
                    "CREATE TABLE IF NOT EXISTS active(scope TEXT NOT NULL, day TEXT NOT NULL, hash TEXT NOT NULL, "
                            + "verified_at TEXT, mtime_ns INTEGER, size INTEGER, PRIMARY KEY(scope,day))",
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
                            + "verified_at TEXT,mtime_ns INTEGER,size INTEGER,sha256 TEXT)",
                    "CREATE TABLE IF NOT EXISTS bt_verified_versions(hash TEXT PRIMARY KEY)",
                    "CREATE TABLE IF NOT EXISTS subscriptions(id TEXT PRIMARY KEY,body TEXT,next_run REAL DEFAULT 0)",
                    "CREATE TABLE IF NOT EXISTS subscription_packages(id TEXT PRIMARY KEY,body TEXT NOT NULL)")) {
                statement.execute(sql);
            }
            migrateLegacySchema(connection);
            statement.execute("CREATE INDEX IF NOT EXISTS entries_scope ON entries(scope,day)");
            return true;
        } catch (SQLException error) {
            throw new StorageException(error);
        }
    }

    /**
     * Safely and atomically migrate legacy {@code (dataset, frequency, day)} tables to canonical
     * {@code (scope, day)} schema without losing user records, active pointers, or magnet history.
     */
    private static void migrateLegacySchema(Connection connection) throws SQLException {
        boolean entriesLegacy = hasColumn(connection, "entries", "dataset") || hasColumn(connection, "entries", "frequency");
        boolean activeLegacy = hasColumn(connection, "active", "dataset") || hasColumn(connection, "active", "frequency");
        boolean needVerifiedSha = !hasColumn(connection, "verified_versions", "sha256");
        if (!entriesLegacy && !activeLegacy && !needVerifiedSha) {
            return;
        }
        boolean previousAutoCommit = connection.getAutoCommit();
        connection.setAutoCommit(false);
        try (var statement = connection.createStatement()) {
            if (entriesLegacy) {
                boolean hasScope = hasColumn(connection, "entries", "scope");
                String scopeExpr = hasScope
                        ? "COALESCE(NULLIF(scope, ''), CASE WHEN frequency IS NULL OR frequency = '' THEN dataset ELSE dataset || '/' || frequency END)"
                        : "CASE WHEN frequency IS NULL OR frequency = '' THEN dataset ELSE dataset || '/' || frequency END";
                statement.execute("DROP TABLE IF EXISTS entries_scope_mig");
                statement.execute("CREATE TABLE entries_scope_mig(hash TEXT PRIMARY KEY, scope TEXT NOT NULL, "
                        + "day TEXT NOT NULL, version INTEGER NOT NULL, body TEXT NOT NULL, UNIQUE(scope,day,version))");
                statement.execute("INSERT OR IGNORE INTO entries_scope_mig(hash, scope, day, version, body) "
                        + "SELECT hash, (" + scopeExpr + ") AS resolved_scope, day, version, "
                        + "CASE WHEN json_extract(body, '$.scope') IS NULL OR json_extract(body, '$.scope') = '' "
                        + "THEN json_set(body, '$.scope', (" + scopeExpr + ")) ELSE body END "
                        + "FROM entries ORDER BY abs(version) DESC, version DESC");
                statement.execute("DROP TABLE entries");
                statement.execute("ALTER TABLE entries_scope_mig RENAME TO entries");
                statement.execute("CREATE INDEX IF NOT EXISTS entries_scope ON entries(scope,day)");
            }
            if (activeLegacy) {
                boolean hasScope = hasColumn(connection, "active", "scope");
                String scopeExpr = hasScope
                        ? "COALESCE(NULLIF(a.scope, ''), CASE WHEN a.frequency IS NULL OR a.frequency = '' THEN a.dataset ELSE a.dataset || '/' || a.frequency END)"
                        : "CASE WHEN a.frequency IS NULL OR a.frequency = '' THEN a.dataset ELSE a.dataset || '/' || a.frequency END";
                statement.execute("DROP TABLE IF EXISTS active_scope_mig");
                statement.execute("CREATE TABLE active_scope_mig(scope TEXT NOT NULL, day TEXT NOT NULL, hash TEXT NOT NULL, "
                        + "verified_at TEXT, mtime_ns INTEGER, size INTEGER, PRIMARY KEY(scope,day))");
                statement.execute("INSERT OR IGNORE INTO active_scope_mig(scope, day, hash, verified_at, mtime_ns, size) "
                        + "SELECT (" + scopeExpr + ") AS resolved_scope, a.day, a.hash, a.verified_at, a.mtime_ns, a.size "
                        + "FROM active a LEFT JOIN entries e ON e.hash = a.hash "
                        + "ORDER BY COALESCE(abs(e.version), 0) DESC, a.verified_at DESC");
                statement.execute("DROP TABLE active");
                statement.execute("ALTER TABLE active_scope_mig RENAME TO active");
                statement.execute("CREATE INDEX IF NOT EXISTS active_hash ON active(hash)");
            }
            if (needVerifiedSha) {
                statement.execute("ALTER TABLE verified_versions ADD COLUMN sha256 TEXT");
            }
            connection.commit();
        } catch (SQLException error) {
            try { connection.rollback(); } catch (SQLException ignored) {}
            throw error;
        } finally {
            connection.setAutoCommit(previousAutoCommit);
        }
    }

    private static boolean hasColumn(Connection connection, String table, String column) throws SQLException {
        try (var statement = connection.createStatement();
             var info = statement.executeQuery("PRAGMA table_info(" + table + ")")) {
            while (info.next()) {
                if (column.equals(info.getString("name"))) return true;
            }
            return false;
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
