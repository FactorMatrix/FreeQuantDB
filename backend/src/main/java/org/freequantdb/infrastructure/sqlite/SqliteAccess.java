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
     * Any key conflict, empty scope, row-count mismatch, or broken {@code active -> entries}
     * reference aborts and rolls back the entire transaction cleanly.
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
                long beforeCount = queryLong(connection, "SELECT COUNT(*) FROM entries");
                String scopeExpr = legacyScopeExpr(connection, "entries", "");
                String oldScopeExpr = legacyScopeExpr(connection, "entries", "old.");
                long emptyScopes = queryLong(connection,
                        "SELECT COUNT(*) FROM entries WHERE (" + scopeExpr + ") IS NULL OR (" + scopeExpr + ") = ''");
                if (emptyScopes > 0) {
                    throw new IllegalArgumentException("Legacy entries migration aborted: " + emptyScopes + " row(s) resolved to an empty scope");
                }
                String entryConflict = firstConflict(connection,
                        "SELECT resolved_scope, day, version, COUNT(*) AS cnt FROM ("
                                + "SELECT (" + scopeExpr + ") AS resolved_scope, day, version FROM entries"
                                + ") GROUP BY resolved_scope, day, version HAVING cnt > 1 LIMIT 1");
                if (entryConflict != null) {
                    throw new IllegalArgumentException("Legacy entries migration conflict on (scope, day, version): "
                            + entryConflict + "; aborted and rolled back to prevent data loss");
                }
                statement.execute("DROP TABLE IF EXISTS entries_scope_mig");
                statement.execute("CREATE TABLE entries_scope_mig(hash TEXT PRIMARY KEY, scope TEXT NOT NULL, "
                        + "day TEXT NOT NULL, version INTEGER NOT NULL, body TEXT NOT NULL, UNIQUE(scope,day,version))");
                statement.execute("INSERT INTO entries_scope_mig(hash, scope, day, version, body) "
                        + "SELECT hash, (" + scopeExpr + ") AS resolved_scope, day, version, "
                        + "CASE WHEN json_valid(body) AND (json_extract(body, '$.scope') IS NULL OR json_extract(body, '$.scope') = '') "
                        + "THEN json_set(body, '$.scope', (" + scopeExpr + ")) ELSE body END "
                        + "FROM entries");
                long afterCount = queryLong(connection, "SELECT COUNT(*) FROM entries_scope_mig");
                if (afterCount != beforeCount) {
                    throw new IllegalArgumentException("Legacy entries migration count mismatch: before="
                            + beforeCount + ", after=" + afterCount);
                }
                long verifiedContent = queryLong(connection,
                        "SELECT COUNT(*) FROM entries old JOIN entries_scope_mig neo ON neo.hash = old.hash "
                                + "WHERE neo.day = old.day AND neo.version = old.version "
                                + "AND neo.scope = (" + oldScopeExpr + ") "
                                + "AND (CASE WHEN json_valid(old.body) THEN COALESCE(json_extract(neo.body, '$.magnet'), '') ELSE neo.body END) "
                                + "  = (CASE WHEN json_valid(old.body) THEN COALESCE(json_extract(old.body, '$.magnet'), '') ELSE old.body END) "
                                + "AND (CASE WHEN json_valid(old.body) THEN COALESCE(json_extract(neo.body, '$.info_hash'), '') ELSE '' END) "
                                + "  = (CASE WHEN json_valid(old.body) THEN COALESCE(json_extract(old.body, '$.info_hash'), '') ELSE '' END)");
                if (verifiedContent != beforeCount) {
                    throw new IllegalArgumentException("Legacy entries migration content verification failed: matched="
                            + verifiedContent + ", expected=" + beforeCount);
                }
                statement.execute("DROP TABLE entries");
                statement.execute("ALTER TABLE entries_scope_mig RENAME TO entries");
                statement.execute("CREATE INDEX IF NOT EXISTS entries_scope ON entries(scope,day)");
            }
            if (activeLegacy) {
                long beforeCount = queryLong(connection, "SELECT COUNT(*) FROM active");
                String scopeExpr = legacyScopeExpr(connection, "active", "");
                long emptyScopes = queryLong(connection,
                        "SELECT COUNT(*) FROM active WHERE (" + scopeExpr + ") IS NULL OR (" + scopeExpr + ") = ''");
                if (emptyScopes > 0) {
                    throw new IllegalArgumentException("Legacy active migration aborted: " + emptyScopes + " row(s) resolved to an empty scope");
                }
                String activeConflict = firstConflict(connection,
                        "SELECT resolved_scope, day, COUNT(*) AS cnt FROM ("
                                + "SELECT (" + scopeExpr + ") AS resolved_scope, day FROM active"
                                + ") GROUP BY resolved_scope, day HAVING cnt > 1 LIMIT 1");
                if (activeConflict != null) {
                    throw new IllegalArgumentException("Legacy active migration conflict on (scope, day): "
                            + activeConflict + "; aborted and rolled back to prevent data loss");
                }
                statement.execute("DROP TABLE IF EXISTS active_scope_mig");
                statement.execute("CREATE TABLE active_scope_mig(scope TEXT NOT NULL, day TEXT NOT NULL, hash TEXT NOT NULL, "
                        + "verified_at TEXT, mtime_ns INTEGER, size INTEGER, PRIMARY KEY(scope,day))");
                statement.execute("INSERT INTO active_scope_mig(scope, day, hash, verified_at, mtime_ns, size) "
                        + "SELECT (" + scopeExpr + ") AS resolved_scope, day, hash, verified_at, mtime_ns, size "
                        + "FROM active");
                long afterCount = queryLong(connection, "SELECT COUNT(*) FROM active_scope_mig");
                if (afterCount != beforeCount) {
                    throw new IllegalArgumentException("Legacy active migration count mismatch: before="
                            + beforeCount + ", after=" + afterCount);
                }
                long brokenRefs = queryLong(connection,
                        "SELECT COUNT(*) FROM active_scope_mig a LEFT JOIN entries e ON e.hash = a.hash "
                                + "WHERE e.hash IS NULL OR e.scope != a.scope OR e.day != a.day");
                if (brokenRefs > 0) {
                    throw new IllegalArgumentException("Legacy active migration referential integrity check failed: "
                            + brokenRefs + " active row(s) do not match a valid entries record");
                }
                statement.execute("DROP TABLE active");
                statement.execute("ALTER TABLE active_scope_mig RENAME TO active");
                statement.execute("CREATE INDEX IF NOT EXISTS active_hash ON active(hash)");
            }
            if (needVerifiedSha) {
                long beforeVerified = queryLong(connection, "SELECT COUNT(*) FROM verified_versions");
                statement.execute("ALTER TABLE verified_versions ADD COLUMN sha256 TEXT");
                long afterVerified = queryLong(connection, "SELECT COUNT(*) FROM verified_versions");
                if (afterVerified != beforeVerified) {
                    throw new IllegalArgumentException("verified_versions migration count mismatch: before="
                            + beforeVerified + ", after=" + afterVerified);
                }
            }
            connection.commit();
        } catch (SQLException | RuntimeException error) {
            try { connection.rollback(); } catch (SQLException ignored) {}
            throw error;
        } finally {
            connection.setAutoCommit(previousAutoCommit);
        }
    }

    private static String legacyScopeExpr(Connection connection, String table, String prefix) throws SQLException {
        String p = prefix == null ? "" : prefix;
        boolean dataset = hasColumn(connection, table, "dataset");
        boolean frequency = hasColumn(connection, table, "frequency");
        String fallback = !dataset ? "NULL" : !frequency ? "trim(" + p + "dataset)"
                : "CASE WHEN " + p + "frequency IS NULL OR trim(" + p + "frequency) = '' "
                        + "THEN trim(" + p + "dataset) ELSE trim(" + p + "dataset) || '/' || trim(" + p + "frequency) END";
        return hasColumn(connection, table, "scope")
                ? "COALESCE(NULLIF(trim(" + p + "scope), ''), " + fallback + ")" : fallback;
    }

    private static long queryLong(Connection connection, String sql) throws SQLException {
        try (var statement = connection.createStatement();
             var rs = statement.executeQuery(sql)) {
            return rs.next() ? rs.getLong(1) : 0L;
        }
    }

    private static String firstConflict(Connection connection, String sql) throws SQLException {
        try (var statement = connection.createStatement();
             var rs = statement.executeQuery(sql)) {
            if (!rs.next()) return null;
            int cols = rs.getMetaData().getColumnCount();
            var parts = new java.util.ArrayList<String>(cols);
            for (int i = 1; i <= cols; i++) {
                parts.add(rs.getMetaData().getColumnLabel(i) + "=" + rs.getString(i));
            }
            return String.join(", ", parts);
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
