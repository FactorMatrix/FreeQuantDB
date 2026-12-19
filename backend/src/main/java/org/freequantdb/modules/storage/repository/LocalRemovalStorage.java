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
        return localRemovalStorage(Step.COMMITTED, args);
    }

    public Object removalForget(Map<String, Object> args) {
        return localRemovalStorage(Step.FORGET, args);
    }

    @SdkOperation("removal.commit")
    public Object removalCommit(Map<String, Object> args) {
        return localRemovalStorage(Step.COMMIT, args);
    }

    private enum Step {
        COMMITTED, FORGET, COMMIT
    }

    private Object localRemovalStorage(Step operation, Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), (operation == Step.COMMITTED), connection -> {
            if (!(args.get("id") instanceof String id) || !id.matches("[a-f0-9]{32}"))
                throw new IllegalArgumentException("Invalid removal identity");
            return switch (operation) {
                case COMMITTED -> committed(connection, id);
                case FORGET -> forget(connection, id);
                case COMMIT -> commit(connection, id, args);
                default -> throw new IllegalArgumentException("Unknown removal operation");
            };
        });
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
        try (var statement = connection.prepareStatement("DELETE FROM active WHERE dataset=? AND frequency=? AND day=?")) {
            for (Object value : (java.util.List<?>) args.get("keys")) {
                if (!(value instanceof java.util.List<?> key) || key.size() != 3)
                    throw new IllegalArgumentException("Invalid package partition");
                for (int i = 0; i < 3; i++) statement.setObject(i + 1, key.get(i));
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
