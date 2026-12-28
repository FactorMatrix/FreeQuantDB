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

    private Object record(Connection connection, Map<String, Object> args) throws SQLException {
        Object id = args.get("id"), mtime = args.get("mtime_ns"), size = args.get("size");
        if (!(id instanceof String) || !(mtime instanceof Number) || !(size instanceof Number))
            throw new IllegalArgumentException("Invalid package verification evidence");
        try (var statement = connection.prepareStatement("INSERT INTO verified_versions VALUES(?,?,?,?) "
                + "ON CONFLICT(hash) DO UPDATE SET verified_at=excluded.verified_at,"
                + "mtime_ns=excluded.mtime_ns,size=excluded.size")) {
            statement.setObject(1, id); statement.setString(2, SqliteAccess.now());
            statement.setObject(3, mtime); statement.setObject(4, size); statement.executeUpdate();
        }
        boolean bt = "bt".equals(args.get("verification"));
        try (var statement = connection.prepareStatement(bt
                ? "INSERT OR IGNORE INTO bt_verified_versions VALUES(?)"
                : "DELETE FROM bt_verified_versions WHERE hash=?")) {
            statement.setObject(1, id); statement.executeUpdate();
        }
        if (!Boolean.TRUE.equals(args.get("activate"))) return true;
        if (!(args.get("key") instanceof List<?> key) || key.size() != 3)
            throw new IllegalArgumentException("Invalid package partition");
        var rank = new LinkedHashMap<String, Object>();
        rank.put("version", args.get("version")); rank.put("sparse", args.get("sparse"));
        rank.put("published_version", args.get("published_version"));
        long incoming = ((Number) revisions.inventoryRank(rank)).longValue();
        try (var statement = connection.prepareStatement("SELECT e.version FROM active a "
                + "JOIN entries e ON e.hash=a.hash WHERE a.dataset=? AND a.frequency=? AND a.day=?")) {
            for (int i = 0; i < key.size(); i++) statement.setObject(i + 1, key.get(i));
            try (var rows = statement.executeQuery()) {
                if (rows.next() && InventoryRevisions.compare(rows.getLong(1), incoming) > 0) return false;
            }
        }
        String scope = null;
        try (var statement = connection.prepareStatement("SELECT scope FROM entries WHERE hash=?")) {
            statement.setObject(1, id);
            try (var rows = statement.executeQuery()) { if (rows.next()) scope = rows.getString(1); }
        }
        if (scope == null || scope.isBlank()) scope = String.valueOf(key.get(0));
        try (var statement = connection.prepareStatement(
                "INSERT INTO active(dataset,frequency,day,hash,verified_at,mtime_ns,size,scope) VALUES(?,?,?,?,?,?,?,?) "
                + "ON CONFLICT(dataset,frequency,day) DO UPDATE SET hash=excluded.hash,"
                + "verified_at=excluded.verified_at,mtime_ns=excluded.mtime_ns,size=excluded.size,scope=excluded.scope")) {
            for (int i = 0; i < key.size(); i++) statement.setObject(i + 1, key.get(i));
            statement.setObject(4, id); statement.setString(5, SqliteAccess.now());
            statement.setObject(6, mtime); statement.setObject(7, size); statement.setString(8, scope);
            statement.executeUpdate();
        }
        return true;
    }

    private Object rollback(Connection connection, Map<String, Object> args) throws SQLException {
        if (!(args.get("key") instanceof List<?> key) || key.size() != 3 || !(args.get("id") instanceof String id))
            throw new IllegalArgumentException("Invalid package rollback");
        Object previous = args.get("previous");
        String current = null;
        try (var statement = connection.prepareStatement("SELECT hash FROM active WHERE dataset=? AND frequency=? AND day=?")) {
            for (int i = 0; i < 3; i++) statement.setObject(i + 1, key.get(i));
            try (var rows = statement.executeQuery()) { if (rows.next()) current = rows.getString(1); }
        }
        if (current != null && !current.equals(id) && !Objects.equals(current, previous))
            throw new IllegalArgumentException("Publication advanced concurrently; cannot roll it back");
        if (id.equals(current)) {
            try (var statement = connection.prepareStatement("DELETE FROM active WHERE dataset=? AND frequency=? AND day=?")) {
                for (int i = 0; i < 3; i++) statement.setObject(i + 1, key.get(i));
                statement.executeUpdate();
            }
            if (previous != null) {
                if (!(args.get("mtime_ns") instanceof Number) || !(args.get("size") instanceof Number))
                    throw new IllegalArgumentException("Invalid rollback file evidence");
                String prevScope = null;
                try (var lookup = connection.prepareStatement("SELECT scope FROM entries WHERE hash=?")) {
                    lookup.setObject(1, previous);
                    try (var rows = lookup.executeQuery()) { if (rows.next()) prevScope = rows.getString(1); }
                }
                if (prevScope == null || prevScope.isBlank()) prevScope = String.valueOf(key.get(0));
                try (var statement = connection.prepareStatement(
                        "INSERT INTO active(dataset,frequency,day,hash,verified_at,mtime_ns,size,scope) VALUES(?,?,?,?,?,?,?,?)")) {
                    for (int i = 0; i < 3; i++) statement.setObject(i + 1, key.get(i));
                    statement.setObject(4, previous); statement.setString(5, SqliteAccess.now());
                    statement.setObject(6, args.get("mtime_ns")); statement.setObject(7, args.get("size"));
                    statement.setString(8, prevScope);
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
