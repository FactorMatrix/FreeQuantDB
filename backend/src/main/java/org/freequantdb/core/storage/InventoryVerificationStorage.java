package org.freequantdb.core.storage;

import org.freequantdb.core.catalog.InventoryRevisions;
import org.freequantdb.core.management.ManagementDomain;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Atomically record verified bytes and activate only the current package revision. */
@Service
public class InventoryVerificationStorage implements ManagementDomain {
    private final InventoryRevisions revisions;

    public InventoryVerificationStorage(InventoryRevisions revisions) { this.revisions = revisions; }

    @Override public Set<String> operations() { return Set.of("inventory.record_verification"); }

    @Override public Object handle(String operation, Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false, connection -> record(connection, args));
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
        long incoming = ((Number) revisions.handle("inventory.rank", rank)).longValue();
        try (var statement = connection.prepareStatement("SELECT e.version FROM active a "
                + "JOIN entries e ON e.hash=a.hash WHERE a.dataset=? AND a.frequency=? AND a.day=?")) {
            for (int i = 0; i < key.size(); i++) statement.setObject(i + 1, key.get(i));
            try (var rows = statement.executeQuery()) {
                if (rows.next() && InventoryRevisions.compare(rows.getLong(1), incoming) > 0) return false;
            }
        }
        try (var statement = connection.prepareStatement("INSERT INTO active VALUES(?,?,?,?,?,?,?) "
                + "ON CONFLICT(dataset,frequency,day) DO UPDATE SET hash=excluded.hash,"
                + "verified_at=excluded.verified_at,mtime_ns=excluded.mtime_ns,size=excluded.size")) {
            for (int i = 0; i < key.size(); i++) statement.setObject(i + 1, key.get(i));
            statement.setObject(4, id); statement.setString(5, SqliteAccess.now());
            statement.setObject(6, mtime); statement.setObject(7, size); statement.executeUpdate();
        }
        return true;
    }
}
