package org.freequantdb.modules.storage.api;

import com.fasterxml.jackson.core.JsonProcessingException;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Public read API for local package inventory, active verification pointers, and calendar coverage.
 * External modules must depend on this interface instead of {@code modules.storage.repository}.
 */
public interface InventoryReadApi {
    record LocalPackage(String identity, long size, long modified, String first, String last) {}
    record LocalTask(String status, String reason) {}
    record ActiveRecord(String hash, String day, long size, long modified, String file, String verification, String sha256) {}
    record ActiveFile(String path, long size, long modified) {}
    record CalendarSnapshot(Map<String, LocalPackage> files, Map<String, LocalTask> tasks) {
        public static CalendarSnapshot empty() { return new CalendarSnapshot(Map.of(), Map.of()); }
    }
    record MarketInventory(List<Map<String, Object>> published, List<Map<String, Object>> active,
                           List<Map<String, Object>> children) {}

    ActiveRecord activeForScopeDay(Path database, String scope, String day);
    Map<String, ActiveRecord> activeByScope(Path database, String scope);
    CalendarSnapshot calendarByScope(Path database, String scope, List<String> identities);
    CalendarSnapshot calendar(Path database, String dataset, String frequency, List<String> identities);
    List<String> suggestedSymbols(Path db, String scope, Set<String> ids);

    MarketInventory marketInventoryByScope(Path database, String scope, String first, String last);
    MarketInventory marketInventoryByScope(Path database, String scope, String first, String last,
                                           boolean publishedArchives, boolean includePublished);
    MarketInventory marketInventory(Path database, String dataset, String frequency, String first, String last);
    MarketInventory marketInventory(Path database, String dataset, String frequency, String first, String last,
                                    boolean publishedArchives);
    MarketInventory instrumentInventoryByScope(Path database, String scope);
    MarketInventory instrumentInventory(Path database, String dataset, String frequency);

    Map<String, ActiveFile> activeEvidenceByScope(Path database, String scope);
    Map<String, ActiveFile> activeEvidence(Path database, String dataset, String frequency);

    Object inventoryEntries(Map<String, Object> args);
    Object inventoryByHash(Map<String, Object> args);
    Object inventoryDayFacts(Map<String, Object> args);
    Object inventoryVerified(Map<String, Object> args);
    Object inventoryActive(Map<String, Object> args);
    Object inventoryActiveFiles(Map<String, Object> args);
    Object inventoryActiveHash(Map<String, Object> args);

    Object byHash(Connection connection, Object ids) throws SQLException, JsonProcessingException;
    Object verified(Connection connection, Object id) throws SQLException;
    Object active(Connection connection, Map<String, Object> args) throws SQLException, JsonProcessingException;
}
