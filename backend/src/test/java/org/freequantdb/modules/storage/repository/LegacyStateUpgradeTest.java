package org.freequantdb.modules.storage.repository;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.LinkedHashMap;
import java.util.Map;
import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.modules.market.service.MarketDefinitions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Real 0.2.7/0.2.8 persisted formats, not freshly created scope-only test state. */
class LegacyStateUpgradeTest {
    @TempDir Path directory;
    private final ObjectMapper json = new ObjectMapper();

    @Test
    void upgradesLegacySubscriptionsWithoutResettingSelectionOrSchedule() throws Exception {
        Path db = directory.resolve("subscriptions.sqlite3");
        SqliteAccess.initialize(db.toString());
        String id = "cn/stock/base/1d";
        var old = new LinkedHashMap<String,Object>();
        old.put("dataset", "cn/stock/base");
        old.put("frequency", "1d");
        old.put("download", true);
        old.put("enabled", false);
        old.put("interval", 7200);
        old.put("timezone", "Asia/Shanghai");
        old.put("start_date", "2025-01-01");
        old.put("source", "https://example.invalid/catalog");
        old.put("generation", "unchanged-generation");
        old.put("running_job", "existing-job");
        old.put("last_check", "2026-12-20");
        old.put("last_result", Map.of("updated", 2));
        String oldJson = json.writeValueAsString(old);
        String selected = json.writeValueAsString(Map.of("cn/stock/base/1d/2025/2025.parquet.json", "a".repeat(40)));
        try (var c = DriverManager.getConnection("jdbc:sqlite:" + db);
             var subscription = c.prepareStatement("INSERT INTO subscriptions(id,body,next_run) VALUES(?,?,?)");
             var packages = c.prepareStatement("INSERT INTO subscription_packages(id,body) VALUES(?,?)")) {
            subscription.setString(1, id);
            subscription.setString(2, oldJson);
            subscription.setDouble(3, 1970000000.5);
            subscription.executeUpdate();
            packages.setString(1, id);
            packages.setString(2, selected);
            packages.executeUpdate();
        }
        var storage = new RegistryStorage(json, new MarketDefinitions(json));
        storage.registryInitialize(Map.of("path", db.toString()));
        String migrated;
        try (var c = DriverManager.getConnection("jdbc:sqlite:" + db);
             var rows = c.createStatement().executeQuery("SELECT body,next_run FROM subscriptions WHERE id='" + id + "'")) {
            assertTrue(rows.next());
            migrated = rows.getString(1);
            assertEquals(1970000000.5, rows.getDouble(2), 0.001);
        }
        var body = json.readValue(migrated, new TypeReference<Map<String,Object>>() {});
        assertEquals(id, body.get("scope"));
        assertFalse(body.containsKey("dataset"));
        assertFalse(body.containsKey("frequency"));
        for (String key : old.keySet()) {
            if (!key.equals("dataset") && !key.equals("frequency")) assertEquals(old.get(key), body.get(key), key);
        }
        assertEquals(json.readTree(selected), json.valueToTree(storage.subscriptionPackages(Map.of("path", db.toString(), "id", id))));
        storage.registryInitialize(Map.of("path", db.toString()));
        try (var c = DriverManager.getConnection("jdbc:sqlite:" + db);
             var rows = c.createStatement().executeQuery("SELECT body FROM subscriptions WHERE id='" + id + "'")) {
            assertTrue(rows.next());
            assertEquals(migrated, rows.getString(1), "Second upgrade must be idempotent");
        }
    }

    @Test
    void mismatchedLegacySubscriptionAbortsWithoutPartialRewrite() throws Exception {
        Path db = directory.resolve("conflict.sqlite3");
        SqliteAccess.initialize(db.toString());
        try (var c = DriverManager.getConnection("jdbc:sqlite:" + db);
             var rows = c.prepareStatement("INSERT INTO subscriptions(id,body,next_run) VALUES(?,?,?)")) {
            rows.setString(1, "cn/stock/base/1d");
            rows.setString(2, "{\"dataset\":\"cn/stock/base\",\"frequency\":\"1d\"}");
            rows.setDouble(3, 10); rows.executeUpdate();
            rows.setString(1, "other/invalid");
            rows.setString(2, "{\"dataset\":\"cn/stock/base\",\"frequency\":\"1m\"}");
            rows.setDouble(3, 20); rows.executeUpdate();
        }
        var storage = new RegistryStorage(json, new MarketDefinitions(json));
        assertThrows(IllegalArgumentException.class, () -> storage.registryInitialize(Map.of("path", db.toString())));
        try (var c = DriverManager.getConnection("jdbc:sqlite:" + db);
             var rows = c.createStatement().executeQuery("SELECT body FROM subscriptions WHERE id='cn/stock/base/1d'")) {
            assertTrue(rows.next());
            assertFalse(json.readTree(rows.getString(1)).has("scope"), "Atomic migration must roll back all rows");
        }
    }

    @Test
    void migratesIntermediateDatabaseWithDatasetColumnButNoFrequencyColumn() throws Exception {
        Path db = directory.resolve("partial.sqlite3");
        String hash = "b".repeat(40), scope = "custom/macro/gdp";
        try (var c = DriverManager.getConnection("jdbc:sqlite:" + db);
             var sql = c.createStatement()) {
            sql.execute("CREATE TABLE entries(hash TEXT PRIMARY KEY, dataset TEXT, day TEXT, version INTEGER, body TEXT NOT NULL)");
            sql.execute("CREATE TABLE active(dataset TEXT, day TEXT, hash TEXT, verified_at TEXT, mtime_ns INTEGER, size INTEGER)");
            sql.execute("INSERT INTO entries VALUES('" + hash + "','" + scope + "','2026-12-24',1,'{\"info_hash\":\"" + hash + "\"}')");
            sql.execute("INSERT INTO active VALUES('" + scope + "','2026-12-24','" + hash + "',null,1,123)");
        }
        SqliteAccess.initialize(db.toString());
        try (var c = DriverManager.getConnection("jdbc:sqlite:" + db);
             var sql = c.createStatement();
             var row = sql.executeQuery("SELECT e.scope,a.scope,json_extract(e.body,'$.scope') FROM entries e JOIN active a ON a.hash=e.hash")) {
            assertTrue(row.next());
            assertEquals(scope, row.getString(1));
            assertEquals(scope, row.getString(2));
            assertEquals(scope, row.getString(3));
        }
    }
}
