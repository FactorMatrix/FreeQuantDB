package org.freequantdb.modules.storage.api;

import com.fasterxml.jackson.core.JsonProcessingException;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/**
 * Public write API for registering immutable package identities inside a SQLite transaction.
 * External modules must depend on this interface instead of {@code modules.storage.repository}.
 */
public interface InventoryWriteApi {
    record Resolution(Map<String, Object> entry, Object slot) {}

    static List<Object> key(Map<String, Object> entry) {
        Object kind = entry.get("period_kind");
        Object day = "day".equals(kind) ? entry.get("trading_date") : kind + ":" + entry.get("period");
        return List.of(entry.get("dataset"), entry.get("frequency"), day);
    }

    Resolution resolve(Connection connection, Map<String, Object> incoming) throws SQLException, JsonProcessingException;

    Map<String, Object> write(Connection connection, Map<String, Object> incoming) throws SQLException, JsonProcessingException;
}
