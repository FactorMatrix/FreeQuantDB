package org.freequantdb.infrastructure.sqlite;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.sqlite.SQLiteConfig;
import org.freequantdb.common.StorageException;
import org.sqlite.SQLiteOpenMode;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;

/** Run one bounded transaction against an existing data-root database. */
public final class SqliteAccess {
    /** Canonical v2 scope-only internal runtime index schema version (stored in PRAGMA user_version). */
    public static final int SCHEMA_VERSION = 2;

    private static final DateTimeFormatter TIMESTAMP = DateTimeFormatter
            .ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS'+00:00'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter BACKUP_STAMP = DateTimeFormatter
            .ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);

    private static final List<String> V2_SCHEMA_SQL = List.of(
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
            "CREATE TABLE IF NOT EXISTS subscription_packages(id TEXT PRIMARY KEY,body TEXT NOT NULL)",
            "CREATE INDEX IF NOT EXISTS entries_scope ON entries(scope,day)");

    private SqliteAccess() {}

    public static String now() { return timestamp(Instant.now()); }
    public static String timestamp(Instant instant) { return TIMESTAMP.format(instant); }

    @FunctionalInterface
    public interface Operation<T> {
        T run(Connection connection) throws SQLException, JsonProcessingException;
    }

    /**
     * Initialize or validate the internal SQLite runtime index ({@code index.sqlite3}).
     *
     * <p>The internal index is strictly scoped to {@link #SCHEMA_VERSION} and is always safely
     * rebuildable from local Parquet data and Catalog descriptors. Unsupported legacy databases
     * ({@code user_version < SCHEMA_VERSION} containing pre-v2 tables or legacy JSON payloads) are
     * moved aside to a timestamped {@code .legacy-*.bak} backup and rebuilt cleanly as a fresh v2
     * database without ever modifying or deleting raw data files, catalog files, or BT metadata.
     * Databases produced by a newer schema version ({@code user_version > SCHEMA_VERSION}) are
     * rejected explicitly to prevent silent downgrade or corruption.
     */
    public static Object initialize(Object filename) {
        if (!(filename instanceof String name) || name.isEmpty())
            throw new IllegalArgumentException("Invalid database path");
        Path path = Path.of(name).toAbsolutePath().normalize();
        try {
            Files.createDirectories(path.getParent());
        } catch (IOException error) {
            throw new StorageException(error);
        }

        SQLiteConfig config = new SQLiteConfig();
        config.setBusyTimeout(30_000);

        String legacyReason = null;
        try {
            if (Files.isRegularFile(path) && Files.size(path) > 0) {
                try (var connection = DriverManager.getConnection("jdbc:sqlite:" + path, config.toProperties())) {
                    int version = pragmaInt(connection, "PRAGMA user_version");
                    if (version > SCHEMA_VERSION) {
                        throw new IllegalArgumentException(
                                "Unsupported index.sqlite3 schema version " + version
                                        + " (supported: " + SCHEMA_VERSION + ")");
                    }
                    if (version == SCHEMA_VERSION) {
                        createV2Schema(connection);
                        return true;
                    }
                    if (hasUserTables(connection)) {
                        legacyReason = detectIncompatibleLegacyState(connection);
                    }
                    if (legacyReason == null) {
                        createV2Schema(connection);
                        try (var statement = connection.createStatement()) {
                            statement.execute("PRAGMA user_version = " + SCHEMA_VERSION);
                        }
                        return true;
                    }
                    // Fold any pending WAL frames into the database before closing and moving it aside.
                    try (var statement = connection.createStatement()) {
                        statement.execute("PRAGMA wal_checkpoint(TRUNCATE)");
                    } catch (SQLException ignored) {
                        // Ignore checkpoint errors on non-WAL or partially initialized legacy files.
                    }
                }
            }
        } catch (SQLException | IOException error) {
            throw new StorageException(error);
        }

        if (legacyReason != null) {
            if (ResidentConnections.isActive(path)) {
                throw new IllegalStateException(
                        "Cannot rebuild legacy index.sqlite3 while resident connection pool is active");
            }
            Path backup = backupLegacyDatabase(path);
            System.err.println("[fqdb] Unsupported legacy index.sqlite3 (" + legacyReason
                    + "); backed up to " + backup.getFileName()
                    + " and rebuilding v" + SCHEMA_VERSION
                    + " runtime index (raw data files and BT metadata are preserved).");
        }

        try (var connection = DriverManager.getConnection("jdbc:sqlite:" + path, config.toProperties())) {
            createV2Schema(connection);
            try (var statement = connection.createStatement()) {
                statement.execute("PRAGMA user_version = " + SCHEMA_VERSION);
            }
            return true;
        } catch (SQLException error) {
            throw new StorageException(error);
        }
    }

    private static void createV2Schema(Connection connection) throws SQLException {
        try (var statement = connection.createStatement()) {
            for (String sql : V2_SCHEMA_SQL) {
                statement.execute(sql);
            }
        }
    }

    private static Path backupLegacyDatabase(Path path) {
        String stamp = BACKUP_STAMP.format(Instant.now());
        String baseName = path.getFileName().toString() + ".legacy-" + stamp;
        Path backup = path.resolveSibling(baseName + ".bak");
        for (int suffix = 1; Files.exists(backup); suffix++) {
            backup = path.resolveSibling(baseName + "-" + suffix + ".bak");
        }
        try {
            Files.move(path, backup, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException atomicUnsupported) {
            try {
                Files.move(path, backup);
            } catch (IOException error) {
                throw new StorageException(error);
            }
        }
        // Remove stale WAL/SHM sidecars that belonged to the moved legacy file so the new DB starts clean.
        try {
            Files.deleteIfExists(path.resolveSibling(path.getFileName() + "-wal"));
            Files.deleteIfExists(path.resolveSibling(path.getFileName() + "-shm"));
        } catch (IOException error) {
            throw new StorageException(error);
        }
        return backup;
    }

    /**
     * Inspect a pre-versioned ({@code user_version < SCHEMA_VERSION}) database and return a concise
     * reason if it contains any non-v2 schema columns or legacy JSON records, or {@code null} if it
     * already matches the canonical v2 contract.
     */
    private static String detectIncompatibleLegacyState(Connection connection) throws SQLException {
        if (hasTable(connection, "entries")) {
            if (!hasColumn(connection, "entries", "scope")
                    || hasColumn(connection, "entries", "dataset")
                    || hasColumn(connection, "entries", "frequency")) {
                return "legacy entries table columns";
            }
            if (hasAnyRow(connection,
                    "SELECT 1 FROM entries WHERE NOT json_valid(body) "
                            + "OR json_extract(body,'$.scope') IS NULL "
                            + "OR trim(CAST(json_extract(body,'$.scope') AS TEXT))='' "
                            + "OR json_type(body,'$.dataset') IS NOT NULL "
                            + "OR json_type(body,'$.frequency') IS NOT NULL LIMIT 1")) {
                return "legacy entries JSON payload";
            }
        }
        if (hasTable(connection, "active")) {
            if (!hasColumn(connection, "active", "scope")
                    || hasColumn(connection, "active", "dataset")
                    || hasColumn(connection, "active", "frequency")) {
                return "legacy active table columns";
            }
        }
        if (hasTable(connection, "verified_versions") && !hasColumn(connection, "verified_versions", "sha256")) {
            return "legacy verified_versions table columns";
        }
        if (hasTable(connection, "datasets") && hasAnyRow(connection,
                "SELECT 1 FROM datasets WHERE NOT json_valid(body) "
                        + "OR (json_type(body,'$.frequencies')='array' AND json_type(body,'$.market_contract') IS NULL) LIMIT 1")) {
            return "legacy parent dataset registry";
        }
        if (hasTable(connection, "subscriptions") && hasAnyRow(connection,
                "SELECT 1 FROM subscriptions WHERE body IS NOT NULL AND ("
                        + "NOT json_valid(body) "
                        + "OR json_type(body,'$.dataset') IS NOT NULL "
                        + "OR json_type(body,'$.frequency') IS NOT NULL "
                        + "OR (id<>'catalog' AND (json_extract(body,'$.scope') IS NULL "
                        + "    OR trim(CAST(json_extract(body,'$.scope') AS TEXT))=''))) LIMIT 1")) {
            return "legacy subscription payload";
        }
        if (hasTable(connection, "tasks") && hasAnyRow(connection,
                "SELECT 1 FROM tasks WHERE NOT json_valid(body) "
                        + "OR (json_type(body,'$.entry')='object' AND ("
                        + "    json_extract(body,'$.entry.scope') IS NULL "
                        + "    OR trim(CAST(json_extract(body,'$.entry.scope') AS TEXT))='' "
                        + "    OR json_type(body,'$.entry.dataset') IS NOT NULL "
                        + "    OR json_type(body,'$.entry.frequency') IS NOT NULL)) LIMIT 1")) {
            return "legacy task payload";
        }
        if (hasTable(connection, "dataset_patterns") && hasAnyRow(connection,
                "SELECT 1 FROM dataset_patterns WHERE NOT json_valid(rules) OR json_type(rules)<>'object' LIMIT 1")) {
            return "legacy dataset_patterns payload";
        }
        if (hasTable(connection, "subscription_packages") && hasAnyRow(connection,
                "SELECT 1 FROM subscription_packages WHERE NOT json_valid(body) OR json_type(body)<>'object' LIMIT 1")) {
            return "legacy subscription_packages payload";
        }
        return null;
    }

    private static int pragmaInt(Connection connection, String sql) throws SQLException {
        try (var statement = connection.createStatement();
             var rs = statement.executeQuery(sql)) {
            return rs.next() ? rs.getInt(1) : 0;
        }
    }

    private static boolean hasUserTables(Connection connection) throws SQLException {
        return hasAnyRow(connection, "SELECT 1 FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' LIMIT 1");
    }

    private static boolean hasTable(Connection connection, String table) throws SQLException {
        try (var statement = connection.prepareStatement(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=? LIMIT 1")) {
            statement.setString(1, table);
            try (var rs = statement.executeQuery()) {
                return rs.next();
            }
        }
    }

    private static boolean hasAnyRow(Connection connection, String sql) throws SQLException {
        try (var statement = connection.createStatement();
             var rs = statement.executeQuery(sql)) {
            return rs.next();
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
