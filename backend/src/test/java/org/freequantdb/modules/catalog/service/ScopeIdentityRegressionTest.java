package org.freequantdb.modules.catalog.service;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.model.InventoryRevisions;
import org.freequantdb.modules.download.model.MagnetEntries;
import org.freequantdb.modules.download.repository.TaskStorage;
import org.freequantdb.modules.storage.model.EntryContract;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;
import org.freequantdb.modules.storage.repository.InventoryStorage;
import org.freequantdb.modules.storage.service.SnapshotFiles;
import org.freequantdb.modules.transfer.service.SeedingManagement;
import org.freequantdb.modules.workbench.service.CalendarCatalog;
import org.freequantdb.modules.workbench.service.CalendarEvidence;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

class ScopeIdentityRegressionTest {
    private final ObjectMapper json = new ObjectMapper();

    private static final List<String> SCOPES = List.of(
            "cn/etf/base/1d",
            "crypto/binance/spot/base/1m",
            "crypto/binance/future/funding_rate",
            "custom",
            "custom/depth2",
            "custom/a/b/c/d/e");

    @Test
    void enforcesCanonicalScopeAcrossManifestEntriesSnapshotsAndStorage(@TempDir Path dir) throws Exception {
        Path db = dir.resolve("index.sqlite3");
        SqliteAccess.initialize(db.toString());
        var revisions = new InventoryRevisions();
        var invWrite = new InventoryStorage(json, revisions);
        var invQuery = new InventoryQueryStorage(json, revisions);
        var taskStorage = new TaskStorage(json, invWrite);

        int idx = 0;
        for (String scope : SCOPES) {
            idx++;
            String hash = String.format("%040x", idx);
            String magnet = "magnet:?xt=urn:btih:" + hash;
            Map<String, Object> pack = new LinkedHashMap<>();
            pack.put("scope", scope);
            pack.put("period", "20261201");
            pack.put("magnet", magnet);
            pack.put("size_bytes", 1024L * idx);
            if (scope.endsWith("/1d")) pack.put("frequency", "1d");
            if (scope.endsWith("/1m")) pack.put("frequency", "1m");

            var entry = MagnetEntries.fromPackage(pack);
            assertEquals(scope, entry.get("scope"));
            assertEquals("data/" + CatalogManifest.filePath(scope, "20261201"), entry.get("file"));
            assertDoesNotThrow(() -> EntryContract.validateMagnet(entry));
            assertDoesNotThrow(() -> SnapshotFiles.immutable(dir, entry));

            // Write to SQLite and verify scope-only query round-trip.
            SqliteAccess.transaction(db.toString(), false, conn -> invWrite.write(conn, entry));
            @SuppressWarnings("unchecked")
            var foundEntries = (List<Map<String, Object>>) invQuery.inventoryEntries(
                    Map.of("path", db.toString(), "scope", scope, "latest", true));
            assertEquals(1, foundEntries.size(), "Expected entry for scope " + scope);
            assertEquals(scope, foundEntries.get(0).get("scope"));

            // Verify SeedingManagement filters strictly by scope.
            assertTrue(SeedingManagement.selected(entry, Map.of("provider_scopes", List.of(scope))));
            assertFalse(SeedingManagement.selected(entry, Map.of("provider_scopes", List.of("other/scope"))));

            // Verify TaskStorage filters strictly by scope.
            taskStorage.taskEnqueue(Map.of(
                    "path", db.toString(),
                    "id", hash,
                    "entry", entry,
                    "force", true,
                    "kind", "download"));
            var taskPage = taskStorage.page(db.toString(), List.of(hash), Map.of("scope", scope), 0, 10);
            assertEquals(1, taskPage.total(), "Expected 1 task for scope " + scope);
            assertEquals(hash, taskPage.rows().get(0).get("id"));
        }

        // Verify missing scope is strictly rejected everywhere in generic layers.
        assertThrows(IllegalArgumentException.class,
                () -> CatalogManifest.requireScope(Map.of("dataset", "cn/etf/base", "frequency", "1d")));
        var missingScopeEntry = new LinkedHashMap<>(MagnetEntries.forScope("cn/etf/base/1d", "20261201", "magnet:?xt=urn:btih:" + "a".repeat(40), "1d"));
        missingScopeEntry.remove("scope");
        assertThrows(IllegalArgumentException.class, () -> EntryContract.validateMagnet(missingScopeEntry));
        assertThrows(IllegalArgumentException.class, () -> SnapshotFiles.immutable(dir, missingScopeEntry));
    }
}
