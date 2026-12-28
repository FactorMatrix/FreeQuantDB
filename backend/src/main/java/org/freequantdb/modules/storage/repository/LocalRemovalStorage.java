package org.freequantdb.modules.storage.repository;

import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.common.SdkOperation;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.Set;

/** Commit and recover a journalled local-file removal in a single database transaction. */
@Service
public class LocalRemovalStorage {
    private final ObjectMapper mapper;
    public LocalRemovalStorage(ObjectMapper mapper) { this.mapper = mapper; }

    @SdkOperation("removal.committed")
    public Object removalCommitted(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true, connection -> committed(connection, id(args)));
    }

    public Object removalForget(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false, connection -> forget(connection, id(args)));
    }

    @SdkOperation("removal.commit")
    public Object removalCommit(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false, connection -> commit(connection, id(args), args));
    }

    private static String id(Map<String,Object> args) {
        if (!(args.get("id") instanceof String id) || !id.matches("[a-f0-9]{32}"))
            throw new IllegalArgumentException("Invalid removal identity");
        return id;
    }

    private boolean committed(Connection connection, String id) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT 1 FROM local_removals WHERE id=?")) {
            statement.setString(1, id);
            try (var rows = statement.executeQuery()) { return rows.next(); }
        }
    }
    private boolean forget(Connection connection, String id) throws SQLException {
        try (var statement = connection.prepareStatement("DELETE FROM local_removals WHERE id=?")) {
            statement.setString(1, id); statement.executeUpdate(); return true;
        }
    }
    private boolean commit(Connection connection, String id, Map<String, Object> args)
            throws SQLException, JsonProcessingException {
        if (!(args.get("keys") instanceof java.util.List<?>) || !(args.get("identities") instanceof java.util.List<?>))
            throw new IllegalArgumentException("Invalid removal packages");
        String identities = mapper.writeValueAsString(args.get("identities"));
        try (var statement = connection.prepareStatement("DELETE FROM active WHERE scope=? AND day=?")) {
            for (Object value : (java.util.List<?>) args.get("keys")) {
                if (!(value instanceof java.util.List<?> key) || key.size() != 2)
                    throw new IllegalArgumentException("Invalid package partition");
                statement.setObject(1, key.get(0));
                statement.setObject(2, key.get(1));
                statement.addBatch();
            }
            statement.executeBatch();
        }
        for (String table : new String[]{"verified_versions", "bt_verified_versions"}) {
            try (var statement = connection.prepareStatement("DELETE FROM " + table
                    + " WHERE hash IN (SELECT value FROM json_each(?))")) {
                statement.setString(1, identities); statement.executeUpdate();
            }
        }
        try (var statement = connection.prepareStatement("UPDATE tasks SET status='cancelled',reason='local_data_deleted',"
                + "progress=0,attempts=0,next_retry=0,metrics='{}',updated_at=? "
                + "WHERE id IN (SELECT value FROM json_each(?))")) {
            statement.setString(1, SqliteAccess.now()); statement.setString(2, identities); statement.executeUpdate();
        }
        try (var statement = connection.prepareStatement("INSERT INTO local_removals VALUES(?)")) {
            statement.setString(1, id); statement.executeUpdate();
        }
        return true;
    }
}
