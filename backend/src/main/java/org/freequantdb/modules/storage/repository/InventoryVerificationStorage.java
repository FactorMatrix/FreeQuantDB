package org.freequantdb.modules.storage.repository;

import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.InventoryRevisions;

import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Atomically record verified bytes and activate only the current package revision. */
@Service
public class InventoryVerificationStorage {
    private final InventoryRevisions revisions;

    public InventoryVerificationStorage(InventoryRevisions revisions) { this.revisions = revisions; }

    @SdkOperation("inventory.record_verification")
    public Object recordVerification(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false, connection -> record(connection, args));
    }

    public Object inventoryRollback(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false, connection -> rollback(connection, args));
    }

    /** Remove a stale active pointer when the local file disappeared, changed, or failed verification. */
    public boolean invalidateActive(java.nio.file.Path database, String scope, String day, String expectedHash) {
        return Boolean.TRUE.equals(SqliteAccess.transaction(database.toString(), false, connection -> {
            String sql = expectedHash == null
                    ? "DELETE FROM active WHERE scope=? AND day=?"
                    : "DELETE FROM active WHERE scope=? AND day=? AND hash=?";
            try (var statement = connection.prepareStatement(sql)) {
                statement.setString(1, scope);
                statement.setString(2, day);
                if (expectedHash != null) statement.setString(3, expectedHash);
                return statement.executeUpdate() > 0;
            }
        }));
    }

    private Object record(Connection connection, Map<String, Object> args) throws SQLException {
        Object id = args.get("id"), mtime = args.get("mtime_ns"), size = args.get("size");
        if (!(id instanceof String) || !(mtime instanceof Number) || !(size instanceof Number))
            throw new IllegalArgumentException("Invalid package verification evidence");
        Object verifiedSha = args.get("verified_sha256") instanceof String s && !s.isBlank() ? s : null;
        try (var statement = connection.prepareStatement(
                "INSERT INTO verified_versions(hash,verified_at,mtime_ns,size,sha256) VALUES(?,?,?,?,?) "
                + "ON CONFLICT(hash) DO UPDATE SET verified_at=excluded.verified_at,"
                + "mtime_ns=excluded.mtime_ns,size=excluded.size,"
                + "sha256=COALESCE(excluded.sha256,verified_versions.sha256)")) {
            statement.setObject(1, id); statement.setString(2, SqliteAccess.now());
            statement.setObject(3, mtime); statement.setObject(4, size);
            statement.setObject(5, verifiedSha);
            statement.executeUpdate();
        }
        boolean bt = "bt".equals(args.get("verification"));
        try (var statement = connection.prepareStatement(bt
                ? "INSERT OR IGNORE INTO bt_verified_versions VALUES(?)"
                : "DELETE FROM bt_verified_versions WHERE hash=?")) {
            statement.setObject(1, id); statement.executeUpdate();
        }
        if (!Boolean.TRUE.equals(args.get("activate"))) return true;
        if (!(args.get("key") instanceof List<?> key) || key.size() != 2)
            throw new IllegalArgumentException("Invalid package partition");
        String scope = String.valueOf(key.get(0));
        Object day = key.get(1);
        if (scope.isBlank()) throw new IllegalArgumentException("Invalid package scope");
        var rank = new LinkedHashMap<String, Object>();
        rank.put("version", args.get("version")); rank.put("sparse", args.get("sparse"));
        rank.put("published_version", args.get("published_version"));
        long incoming = ((Number) revisions.inventoryRank(rank)).longValue();
        try (var statement = connection.prepareStatement("SELECT e.version FROM active a "
                + "JOIN entries e ON e.hash=a.hash WHERE a.scope=? AND a.day=?")) {
            statement.setString(1, scope);
            statement.setObject(2, day);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    if (InventoryRevisions.compare(rows.getLong(1), incoming) > 0) return false;
                }
            }
        }
        try (var statement = connection.prepareStatement(
                "INSERT INTO active(scope,day,hash,verified_at,mtime_ns,size) VALUES(?,?,?,?,?,?) "
                + "ON CONFLICT(scope,day) DO UPDATE SET hash=excluded.hash,"
                + "verified_at=excluded.verified_at,mtime_ns=excluded.mtime_ns,size=excluded.size")) {
            statement.setString(1, scope);
            statement.setObject(2, day);
            statement.setObject(3, id);
            statement.setString(4, SqliteAccess.now());
            statement.setObject(5, mtime);
            statement.setObject(6, size);
            statement.executeUpdate();
        }
        return true;
    }

    private Object rollback(Connection connection, Map<String, Object> args) throws SQLException {
        if (!(args.get("key") instanceof List<?> key) || key.size() != 2 || !(args.get("id") instanceof String id))
            throw new IllegalArgumentException("Invalid package rollback");
        String scope = String.valueOf(key.get(0));
        Object day = key.get(1);
        Object previous = args.get("previous");
        String current = null;
        try (var statement = connection.prepareStatement("SELECT hash FROM active WHERE scope=? AND day=?")) {
            statement.setString(1, scope);
            statement.setObject(2, day);
            try (var rows = statement.executeQuery()) { if (rows.next()) current = rows.getString(1); }
        }
        if (current != null && !current.equals(id) && !Objects.equals(current, previous))
            throw new IllegalArgumentException("Publication advanced concurrently; cannot roll it back");
        if (id.equals(current)) {
            try (var statement = connection.prepareStatement("DELETE FROM active WHERE scope=? AND day=?")) {
                statement.setString(1, scope);
                statement.setObject(2, day);
                statement.executeUpdate();
            }
            if (previous != null) {
                if (!(args.get("mtime_ns") instanceof Number) || !(args.get("size") instanceof Number))
                    throw new IllegalArgumentException("Invalid rollback file evidence");
                try (var statement = connection.prepareStatement(
                        "INSERT INTO active(scope,day,hash,verified_at,mtime_ns,size) VALUES(?,?,?,?,?,?)")) {
                    statement.setString(1, scope);
                    statement.setObject(2, day);
                    statement.setObject(3, previous);
                    statement.setString(4, SqliteAccess.now());
                    statement.setObject(5, args.get("mtime_ns"));
                    statement.setObject(6, args.get("size"));
                    statement.executeUpdate();
                }
            }
        }
        for (String table : List.of("verified_versions", "bt_verified_versions")) {
            try (var statement = connection.prepareStatement("DELETE FROM " + table + " WHERE hash=?")) {
                statement.setString(1, id); statement.executeUpdate();
            }
        }
        if (!Boolean.TRUE.equals(args.get("keep_entry"))) {
            try (var statement = connection.prepareStatement(
                    "DELETE FROM entries WHERE hash=? AND NOT EXISTS(SELECT 1 FROM active WHERE hash=?)")) {
                statement.setString(1, id); statement.setString(2, id); statement.executeUpdate();
            }
        }
        return true;
    }
}
