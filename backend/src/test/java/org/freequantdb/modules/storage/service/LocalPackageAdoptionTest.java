package org.freequantdb.modules.storage.service;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageTypeParser;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.metainfo.TorrentJobs;
import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.model.InventoryRevisions;
import org.freequantdb.modules.catalog.repository.DatasetCompanionRepository;
import org.freequantdb.modules.catalog.service.CatalogSyncPolicy;
import org.freequantdb.modules.catalog.service.DatasetSchemaService;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.market.service.MarketDefinitions;
import org.freequantdb.modules.market.service.MinuteDayIndex;
import org.freequantdb.modules.query.service.DescriptorReadService;
import org.freequantdb.modules.query.service.MarketReadService;
import org.freequantdb.modules.query.service.QuerySelection;
import org.freequantdb.modules.query.service.VerifiedMarketRead;
import org.freequantdb.modules.query.service.WorkbenchQueries;
import org.freequantdb.modules.query.vo.MarketRegistryView;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;
import org.freequantdb.modules.storage.repository.InventoryStorage;
import org.freequantdb.modules.storage.repository.InventoryVerificationStorage;
import org.freequantdb.modules.storage.repository.LocalRemovalStorage;
import org.freequantdb.modules.storage.repository.RegistryStorage;
import org.freequantdb.modules.validation.service.FileIntegrityValidator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.DriverManager;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * End-to-end regression suite verifying local data discovery, cryptographic verification,
 * SQLite active adoption, cache reuse, concurrency deduplication, corruption rejection,
 * replacement invalidation, SQLite rebuild recovery, and arbitrary-depth scopes without BT sharing.
 */
class LocalPackageAdoptionTest {
    @TempDir Path tempDir;

    private Path root;
    private Path db;
    private ObjectMapper json;
    private LocalCatalogFiles catalog;
    private InventoryQueryStorage inventoryQuery;
    private InventoryVerificationStorage verificationStorage;
    private LocalPackageAdoption adoption;
    private WorkbenchQueries workbenchQueries;

    @BeforeEach
    void setUp() throws Exception {
        root = tempDir.toRealPath();
        Files.createDirectories(root.resolve("catalog"));
        Files.createDirectories(root.resolve("data"));
        Files.createDirectories(root.resolve(".state/state"));
        Files.createDirectories(root.resolve(".state/history"));
        Files.createDirectories(root.resolve(".state/commits"));
        Files.writeString(root.resolve(".state/root-id.json"), "{\"root_id\":\"test-root\"}");

        json = new ObjectMapper();
        db = root.resolve(".state/state/index.sqlite3");
        var definitions = new MarketDefinitions(json);
        var registryStorage = new RegistryStorage(json, definitions);
        registryStorage.registryInitialize(Map.of("path", db.toString()));
        registryStorage.installDefaults(db.toString());

        var jobs = new AsyncOperations();
        var revisions = new InventoryRevisions();
        var invWrite = new InventoryStorage(json, revisions);
        inventoryQuery = new InventoryQueryStorage(json, revisions);
        verificationStorage = new InventoryVerificationStorage(revisions);
        catalog = new LocalCatalogFiles(json, new CatalogSyncPolicy(), jobs);
        var router = new ExecutionRouter(json);
        var removalFiles = new LocalRemovalFiles(new LocalRemovalStorage(json), jobs, json, router);
        var snapshots = new SnapshotFiles(
                jobs, inventoryQuery, verificationStorage, invWrite, revisions, removalFiles, json, definitions, registryStorage);
        adoption = new LocalPackageAdoption(
                catalog, inventoryQuery, verificationStorage, snapshots, new FileIntegrityValidator(), router);

        var marketRead = new MarketReadService(json, new MinuteDayIndex(json), jobs);
        var verifiedRead = new VerifiedMarketRead(inventoryQuery, marketRead, catalog, json);
        var descriptorRead = new DescriptorReadService(inventoryQuery, catalog);
        var registryView = new MarketRegistryView(registryStorage, definitions, json);
        var querySelection = new QuerySelection();
        var schemaService = new DatasetSchemaService(json, new DatasetCompanionRepository(), jobs);
        workbenchQueries = new WorkbenchQueries(
                json, registryView, inventoryQuery, querySelection, verifiedRead, descriptorRead, schemaService, adoption, router);
    }

    @Test
    void adoptsAndQueriesLocalParquetWithBtSharingOffAndReusesCache() throws Exception {
        // Scenario 1 & 2 & 8: BT sharing completely off (no BT session at all);
        // newly present file on disk (e.g. from SMB) is discovered, verified, adopted, and queried;
        // repeated query hits verification cache with 0 additional full verifications.
        String scope = "cn/etf/base/1d";
        var pkg = writeDailyMarketPackage(scope, LocalDate.of(2026, 12, 18), "510300.SH", 4.12, true);
        // Out-of-range package should NOT be scanned/adopted during a targeted range query.
        writeDailyMarketPackage(scope, LocalDate.of(2026, 11, 10), "510300.SH", 3.95, true);

        assertEquals(0, activeCount(scope), "active must start empty before adoption");
        long beforeFull = adoption.fullVerificationCount();
        long beforeCache = adoption.cacheHitCount();

        var index = catalog.rawIndex(root, scope + "/index.json");
        @SuppressWarnings("unchecked")
        var firstResult = (Map<String, Object>) workbenchQueries.query(
                root.toString(),
                db,
                index,
                Map.of("start_date", "2026-12-18", "end_date", "2026-12-18", "limit", 50, "offset", 0),
                () -> List.of()).get("value");
        @SuppressWarnings("unchecked")
        var firstRecords = (List<Map<String, Object>>) firstResult.get("records");
        assertEquals(1, firstRecords.size());
        assertEquals("510300.SH", firstRecords.get(0).get("instrument"));
        assertEquals(1, activeCount(scope), "only the in-range package should be adopted on query");
        assertEquals(beforeFull + 1, adoption.fullVerificationCount(), "first query must perform 1 full verification");
        assertNotNull(inventoryQuery.activeForScopeDay(db, scope, "2026-12-18"));
        assertNull(inventoryQuery.activeForScopeDay(db, scope, "2026-11-10"), "out-of-range package must remain untouched");
        assertTrue(Files.exists(root.resolve(".state/history/" + pkg.infoHash() + "/20261218.parquet")));
        assertTrue(Files.exists(root.resolve(".state/history/" + pkg.infoHash() + "/20261218.parquet.btmeta")));

        // Second identical query must hit cache with 0 full verifications.
        @SuppressWarnings("unchecked")
        var secondResult = (Map<String, Object>) workbenchQueries.query(
                root.toString(),
                db,
                index,
                Map.of("start_date", "2026-12-18", "end_date", "2026-12-18", "limit", 50, "offset", 0),
                () -> List.of()).get("value");
        @SuppressWarnings("unchecked")
        var secondRecords = (List<Map<String, Object>>) secondResult.get("records");
        assertEquals(1, secondRecords.size());
        assertEquals(beforeFull + 1, adoption.fullVerificationCount(), "repeated query must NOT re-hash");
        assertEquals(beforeCache + 1, adoption.cacheHitCount(), "repeated query must hit verification cache");
    }

    @Test
    void manualCopyWithoutMagnetVerifiesSha256AndQueries() throws Exception {
        // Scenario 3: Manually copied Parquet + SHA-256-only catalog descriptor (no magnet at all).
        String scope = "custom/manual/feed";
        var pkg = writeCustomDescriptorPackage(scope, LocalDate.of(2026, 12, 20), "BTCUSDT", 95000.0, false);

        var batch = adoption.adoptScopeRange(root, scope, "2026-12-20", "2026-12-20");
        assertEquals(1, batch.adopted());
        assertTrue(batch.failures().isEmpty());
        var active = inventoryQuery.activeForScopeDay(db, scope, "2026-12-20");
        assertNotNull(active);
        assertEquals("sha256-" + pkg.sha256(), active.hash());
        assertNotEquals(pkg.sha256().substring(0, 40), active.hash(), "Must never forge BT info_hash from sha256[:40]");
        assertEquals("full", active.verification());

        // Query via WorkbenchQueries descriptorPage without forging info_hash
        var index = catalog.rawIndex(root, scope + "/index.json");
        var packRow = new LinkedHashMap<>(catalog.packageFile(root, pkg.descriptorPath()));
        packRow.put("local_status", "available");
        packRow.put("version_status", "current");
        packRow.put("local_hash", active.hash());
        @SuppressWarnings("unchecked")
        var res = (Map<String, Object>) workbenchQueries.query(
                root.toString(),
                db,
                index,
                Map.of("start_date", "2026-12-20", "end_date", "2026-12-20", "limit", 50, "offset", 0),
                () -> List.of(packRow)).get("value");
        @SuppressWarnings("unchecked")
        var records = (List<Map<String, Object>>) res.get("records");
        assertEquals(1, records.size());
        assertEquals("BTCUSDT", records.get(0).get("instrument"));
    }

    @Test
    void recoversMissingActiveRowAndFullSqliteRebuild() throws Exception {
        // Scenario 4 & 5: Missing active rows & full SQLite deletion/rebuild recovery.
        String scope = "cn/etf/base/1d";
        writeDailyMarketPackage(scope, LocalDate.of(2026, 12, 19), "510500.SH", 6.05, true);
        var index = catalog.rawIndex(root, scope + "/index.json");

        // Initial adoption
        assertEquals(1, adoption.adoptScope(root, scope).adopted());
        assertEquals(1, activeCount(scope));

        // Scenario 4: Delete active rows while local files remain -> query auto-recovers.
        try (var conn = DriverManager.getConnection("jdbc:sqlite:" + db);
             var stmt = conn.createStatement()) {
            stmt.executeUpdate("DELETE FROM active");
        }
        assertEquals(0, activeCount(scope));
        @SuppressWarnings("unchecked")
        var afterMissingActive = (Map<String, Object>) workbenchQueries.query(
                root.toString(),
                db,
                index,
                Map.of("start_date", "2026-12-19", "end_date", "2026-12-19", "limit", 50, "offset", 0),
                () -> List.of()).get("value");
        assertEquals(1, ((List<?>) afterMissingActive.get("records")).size());
        assertEquals(1, activeCount(scope), "missing active record must be restored automatically");

        // Scenario 5: Delete entire SQLite database file -> adoptAll rebuilds SQLite & restores index!
        Files.deleteIfExists(db);
        Files.deleteIfExists(Path.of(db + "-wal"));
        Files.deleteIfExists(Path.of(db + "-shm"));
        assertFalse(Files.exists(db));

        var rebuilt = adoption.adoptAll(root, null);
        assertEquals(1, rebuilt.adopted());
        assertTrue(rebuilt.failures().isEmpty());
        assertTrue(Files.exists(db), "SQLite index must be recreated automatically");
        assertEquals(1, activeCount(scope));

        // Re-register built-in dataset metadata and confirm query succeeds cleanly.
        var reinit = new RegistryStorage(json, new MarketDefinitions(json));
        reinit.registryInitialize(Map.of("path", db.toString()));
        reinit.installDefaults(db.toString());
        @SuppressWarnings("unchecked")
        var afterRebuild = (Map<String, Object>) workbenchQueries.query(
                root.toString(),
                db,
                index,
                Map.of("start_date", "2026-12-19", "end_date", "2026-12-19", "limit", 50, "offset", 0),
                () -> List.of()).get("value");
        assertEquals(1, ((List<?>) afterRebuild.get("records")).size());
    }

    @Test
    void rejectsCorruptedFileAndInvalidatesStaleActiveRecord() throws Exception {
        // Scenario 6: Corrupted file must NOT be registered, stale active record must be invalidated,
        // and query must refuse to read with an explicit verification reason.
        String scope = "cn/etf/base/1d";
        var pkg = writeDailyMarketPackage(scope, LocalDate.of(2026, 12, 21), "510300.SH", 4.18, true);
        assertEquals(1, adoption.adoptScope(root, scope).adopted());
        assertEquals(1, activeCount(scope));

        // Corrupt the visible file in place (same size, flipped bytes, bumped mtime)
        // First break hardlink so immutable history copy isn't mutated directly, simulating an external corruption on disk
        byte[] bytes = Files.readAllBytes(pkg.dataFile());
        bytes[bytes.length / 2] ^= 0x5A;
        Files.delete(pkg.dataFile());
        Files.write(pkg.dataFile(), bytes, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);

        var index = catalog.rawIndex(root, scope + "/index.json");
        var error = assertThrows(IllegalArgumentException.class, () -> workbenchQueries.query(
                root.toString(),
                db,
                index,
                Map.of("start_date", "2026-12-21", "end_date", "2026-12-21", "limit", 50, "offset", 0),
                () -> List.of()));
        assertTrue(error.getMessage().contains("sha256_mismatch"),
                "Expected explicit sha256_mismatch reason, got: " + error.getMessage());
        assertEquals(0, activeCount(scope), "corrupted file must invalidate stale active row");
    }

    @Test
    void rejectsCatalogSha256ChangeEvenWhenFileAndMagnetUnchanged() throws Exception {
        String scope = "cn/etf/base/1d";
        var pkg = writeDailyMarketPackage(scope, LocalDate.of(2026, 12, 21), "510300.SH", 4.18, true);
        assertEquals(1, adoption.adoptScope(root, scope).adopted());
        assertEquals(1, activeCount(scope));

        // Tamper only the catalog descriptor's sha256 while keeping magnet & file bytes untouched.
        Path descFile = root.resolve("catalog/" + pkg.descriptorPath());
        @SuppressWarnings("unchecked")
        var tampered = new LinkedHashMap<String, Object>(json.readValue(descFile.toFile(), Map.class));
        tampered.put("sha256", "0".repeat(64));
        Files.writeString(descFile, json.writeValueAsString(tampered));

        var index = catalog.rawIndex(root, scope + "/index.json");
        var error = assertThrows(IllegalArgumentException.class, () -> workbenchQueries.query(
                root.toString(),
                db,
                index,
                Map.of("start_date", "2026-12-21", "end_date", "2026-12-21", "limit", 50, "offset", 0),
                () -> List.of()));
        assertTrue(error.getMessage().contains("SHA-256"),
                "Expected SHA-256 mismatch error, got: " + error.getMessage());
        assertEquals(0, activeCount(scope), "stale active row must be invalidated when catalog sha256 changes");
    }

    @Test
    void replacedFileInvalidatesCacheAndReAdoptsNewVersion() throws Exception {
        // Scenario 7: Replacing file + updating descriptor invalidates old cache and adopts new version.
        String scope = "cn/etf/base/1d";
        var v1 = writeDailyMarketPackage(scope, LocalDate.of(2026, 12, 22), "510300.SH", 4.10, true);
        assertEquals(1, adoption.adoptScope(root, scope).adopted());
        assertEquals(v1.infoHash(), inventoryQuery.activeForScopeDay(db, scope, "2026-12-22").hash());

        // Replace file with updated content & new catalog descriptor (different close price & different hash)
        var v2 = writeDailyMarketPackage(scope, LocalDate.of(2026, 12, 22), "510300.SH", 4.99, true);
        assertNotEquals(v1.infoHash(), v2.infoHash());

        var index = catalog.rawIndex(root, scope + "/index.json");
        @SuppressWarnings("unchecked")
        var res = (Map<String, Object>) workbenchQueries.query(
                root.toString(),
                db,
                index,
                Map.of("start_date", "2026-12-22", "end_date", "2026-12-22", "limit", 50, "offset", 0),
                () -> List.of()).get("value");
        @SuppressWarnings("unchecked")
        var records = (List<Map<String, Object>>) res.get("records");
        assertEquals(1, records.size());
        assertEquals(4.99, ((Number) records.get(0).get("close")).doubleValue(), 1e-6);
        assertEquals(1, activeCount(scope), "only the latest version must remain active");
        assertEquals(v2.infoHash(), inventoryQuery.activeForScopeDay(db, scope, "2026-12-22").hash());
    }

    @Test
    void concurrentQueriesOnSameFileCoalesceIntoSingleAdoption() throws Exception {
        // Scenario 9: Multiple concurrent threads adopting the same uncached file execute only 1 verification.
        String scope = "cn/etf/base/1d";
        var pkg = writeDailyMarketPackage(scope, LocalDate.of(2026, 12, 23), "510300.SH", 4.25, true);
        long beforeFull = adoption.fullVerificationCount();

        int threads = 8;
        var ready = new CountDownLatch(threads);
        var go = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(threads);
        try {
            var tasks = new ArrayList<Future<LocalPackageAdoption.PackageOutcome>>();
            for (int i = 0; i < threads; i++) {
                Callable<LocalPackageAdoption.PackageOutcome> call = () -> {
                    ready.countDown();
                    assertTrue(go.await(5, TimeUnit.SECONDS));
                    return adoption.adoptPackage(root, pkg.descriptorPath());
                };
                tasks.add(pool.submit(call));
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            go.countDown();

            for (var fut : tasks) {
                var outcome = fut.get(15, TimeUnit.SECONDS);
                assertTrue(outcome.status() == LocalPackageAdoption.Status.ADOPTED
                        || outcome.status() == LocalPackageAdoption.Status.CACHED,
                        "Unexpected status: " + outcome);
                assertEquals(pkg.infoHash(), outcome.infoHash());
            }
            assertEquals(beforeFull + 1, adoption.fullVerificationCount(),
                    "Concurrent callers on the same file must coalesce into a single full verification");
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void arbitraryDepthScopesAdoptVerifyAndQueryWithoutSpecialCasing() throws Exception {
        // Scenario 10: Arbitrary-depth scopes (1-level, 4-level, 5-level, 6-level) work identically.
        var scopes = List.of(
                "global",
                "crypto/binance/future/funding_rate",
                "crypto/binance/spot/base/1m",
                "org/vendor/a/b/c/feed");
        LocalDate day = LocalDate.of(2026, 12, 24);
        for (int i = 0; i < scopes.size(); i++) {
            String scope = scopes.get(i);
            String sym = "SYM" + i;
            var pkg = writeCustomDescriptorPackage(scope, day, sym, 100.0 + i, true);
            var batch = adoption.adoptScopeRange(root, scope, "2026-12-24", "2026-12-24");
            assertEquals(1, batch.adopted(), "Scope failed adoption: " + scope);
            assertTrue(batch.failures().isEmpty());
            var active = inventoryQuery.activeForScopeDay(db, scope, "2026-12-24");
            assertNotNull(active, "Missing active row for scope: " + scope);
            assertEquals(pkg.infoHash(), active.hash());

            // Query via WorkbenchQueries (generic descriptor path)
            var index = catalog.rawIndex(root, scope + "/index.json");
            var packRow = new LinkedHashMap<>(catalog.packageFile(root, pkg.descriptorPath()));
            packRow.put("local_status", "available");
            packRow.put("version_status", "current");
            packRow.put("local_hash", active.hash());
            packRow.put("info_hash", active.hash());
            @SuppressWarnings("unchecked")
            var res = (Map<String, Object>) workbenchQueries.query(
                    root.toString(),
                    db,
                    index,
                    Map.of("start_date", "2026-12-24", "end_date", "2026-12-24", "limit", 50, "offset", 0),
                    () -> List.of(packRow)).get("value");
            @SuppressWarnings("unchecked")
            var records = (List<Map<String, Object>>) res.get("records");
            assertEquals(1, records.size(), "Expected 1 record for scope " + scope);
            assertEquals(sym, records.get(0).get("instrument"));
        }
    }

    @Test
    void datasetsWithoutInstrumentTimeOrFrequencyColumnsAdoptAndQueryCleanly() throws Exception {
        LocalDate day = LocalDate.of(2026, 12, 24);
        String period = "20261224";

        // 1. Dataset without instrument_column and without frequency (e.g. macro GDP series)
        String macroScope = "cn/macro/gdp";
        Path macroData = root.resolve("data/" + CatalogManifest.filePath(macroScope, period));
        Files.createDirectories(macroData.getParent());
        var macroSchema = MessageTypeParser.parseMessageType("""
                message macro_gdp {
                  optional int32 date (DATE);
                  optional double gdp_value;
                }
                """);
        try (var writer = ExampleParquetWriter.builder(new LocalOutputFile(macroData))
                .withConf(new PlainParquetConfiguration()).withType(macroSchema).build()) {
            var row = new SimpleGroup(macroSchema);
            row.add("date", (int) day.toEpochDay());
            row.add("gdp_value", 126.06);
            writer.write(row);
        }
        Path macroIndexFile = root.resolve("catalog/" + macroScope + "/index.json");
        Files.createDirectories(macroIndexFile.getParent());
        Files.writeString(macroIndexFile, json.writeValueAsString(Map.of(
                "schema_version", 6, "name", "GDP", "time_column", "date", "fields", List.of("date", "gdp_value"))));
        var macroPkg = writeDescriptor(CatalogManifest.filePath(macroScope, period) + ".json", macroData, day, true);
        assertEquals(1, adoption.adoptScope(root, macroScope).adopted());
        var macroIndex = catalog.rawIndex(root, macroScope + "/index.json");
        var macroPackRow = new LinkedHashMap<>(catalog.packageFile(root, macroPkg.descriptorPath()));
        macroPackRow.put("local_status", "available");
        macroPackRow.put("version_status", "current");
        macroPackRow.put("local_hash", macroPkg.infoHash());
        macroPackRow.put("info_hash", macroPkg.infoHash());
        @SuppressWarnings("unchecked")
        var macroRes = (Map<String, Object>) workbenchQueries.query(
                root.toString(), db, macroIndex,
                Map.of("start_date", "2026-12-24", "end_date", "2026-12-24", "limit", 50, "offset", 0),
                () -> List.of(macroPackRow)).get("value");
        @SuppressWarnings("unchecked")
        var macroRecords = (List<Map<String, Object>>) macroRes.get("records");
        assertEquals(1, macroRecords.size());
        assertEquals(126.06, ((Number) macroRecords.get(0).get("gdp_value")).doubleValue(), 1e-6);

        // 2. Static dataset without time_column and without instrument_column and without frequency
        String staticScope = "reference/taxonomy";
        Path staticData = root.resolve("data/" + CatalogManifest.filePath(staticScope, period));
        Files.createDirectories(staticData.getParent());
        var staticSchema = MessageTypeParser.parseMessageType("""
                message taxonomy {
                  optional binary code (STRING);
                  optional binary label (STRING);
                }
                """);
        try (var writer = ExampleParquetWriter.builder(new LocalOutputFile(staticData))
                .withConf(new PlainParquetConfiguration()).withType(staticSchema).build()) {
            var row = new SimpleGroup(staticSchema);
            row.add("code", "SW2021");
            row.add("label", "Shenwan 2021");
            writer.write(row);
        }
        Path staticIndexFile = root.resolve("catalog/" + staticScope + "/index.json");
        Files.createDirectories(staticIndexFile.getParent());
        Files.writeString(staticIndexFile, json.writeValueAsString(Map.of(
                "schema_version", 6, "name", "Taxonomy", "fields", List.of("code", "label"))));
        var staticPkg = writeDescriptor(CatalogManifest.filePath(staticScope, period) + ".json", staticData, day, false);
        assertEquals(1, adoption.adoptScope(root, staticScope).adopted());
        var staticIndex = catalog.rawIndex(root, staticScope + "/index.json");
        var staticPackRow = new LinkedHashMap<>(catalog.packageFile(root, staticPkg.descriptorPath()));
        staticPackRow.put("local_status", "available");
        staticPackRow.put("version_status", "current");
        staticPackRow.put("local_hash", staticPkg.localHash());
        @SuppressWarnings("unchecked")
        var staticRes = (Map<String, Object>) workbenchQueries.query(
                root.toString(), db, staticIndex,
                Map.of("start_date", "2026-12-24", "end_date", "2026-12-24", "limit", 50, "offset", 0),
                () -> List.of(staticPackRow)).get("value");
        @SuppressWarnings("unchecked")
        var staticRecords = (List<Map<String, Object>>) staticRes.get("records");
        assertEquals(1, staticRecords.size());
        assertEquals("SW2021", staticRecords.get(0).get("code"));
    }

    // ---- helpers ----

    private record WrittenPkg(String descriptorPath, Path dataFile, String sha256, String infoHash, String localHash) {}

    private WrittenPkg writeDailyMarketPackage(
            String scope, LocalDate day, String instrument, double close, boolean includeMagnet) throws Exception {
        String period = day.toString().replace("-", "");
        String relData = "data/" + CatalogManifest.filePath(scope, period);
        String descriptorPath = CatalogManifest.filePath(scope, period) + ".json";
        Path dataFile = root.resolve(relData);
        Files.createDirectories(dataFile.getParent());
        Files.deleteIfExists(dataFile);

        var schema = MessageTypeParser.parseMessageType("""
                message market_1d {
                  optional binary instrument (STRING);
                  optional int32 trading_date (DATE);
                  optional double open;
                  optional double high;
                  optional double low;
                  optional double close;
                  optional double volume;
                  optional double amount;
                  optional double prev_close;
                }
                """);
        try (var writer = ExampleParquetWriter.builder(new LocalOutputFile(dataFile))
                .withConf(new PlainParquetConfiguration()).withType(schema).build()) {
            var row = new SimpleGroup(schema);
            row.add("instrument", instrument);
            row.add("trading_date", (int) day.toEpochDay());
            row.add("open", close);
            row.add("high", close);
            row.add("low", close);
            row.add("close", close);
            row.add("volume", 1000.0);
            row.add("amount", 4000.0);
            row.add("prev_close", close);
            writer.write(row);
        }

        // Write dataset index.json
        Path indexFile = root.resolve("catalog/" + scope + "/index.json");
        Files.createDirectories(indexFile.getParent());
        var indexPayload = new LinkedHashMap<String, Object>();
        indexPayload.put("schema_version", 6);
        indexPayload.put("name", scope);
        indexPayload.put("kind", "market");
        indexPayload.put("instrument_column", "instrument");
        indexPayload.put("time_column", "trading_date");
        indexPayload.put("fields", List.of("instrument", "trading_date", "open", "high", "low", "close",
                "volume", "amount", "prev_close"));
        Files.writeString(indexFile, json.writeValueAsString(indexPayload));

        return writeDescriptor(descriptorPath, dataFile, day, includeMagnet);
    }

    private WrittenPkg writeCustomDescriptorPackage(
            String scope, LocalDate day, String instrument, double value, boolean includeMagnet) throws Exception {
        String period = day.toString().replace("-", "");
        String relData = "data/" + CatalogManifest.filePath(scope, period);
        String descriptorPath = CatalogManifest.filePath(scope, period) + ".json";
        Path dataFile = root.resolve(relData);
        Files.createDirectories(dataFile.getParent());
        Files.deleteIfExists(dataFile);

        var schema = MessageTypeParser.parseMessageType("""
                message custom_feed {
                  required binary instrument (UTF8);
                  required int32 date (DATE);
                  required double val;
                }
                """);
        try (var writer = ExampleParquetWriter.builder(new LocalOutputFile(dataFile))
                .withConf(new PlainParquetConfiguration()).withType(schema).build()) {
            var row = new SimpleGroup(schema);
            row.add("instrument", instrument);
            row.add("date", (int) day.toEpochDay());
            row.add("val", value);
            writer.write(row);
        }

        Path indexFile = root.resolve("catalog/" + scope + "/index.json");
        Files.createDirectories(indexFile.getParent());
        var indexPayload = new LinkedHashMap<String, Object>();
        indexPayload.put("schema_version", 6);
        indexPayload.put("name", scope);
        indexPayload.put("instrument_column", "instrument");
        indexPayload.put("time_column", "date");
        indexPayload.put("fields", List.of("instrument", "date", "val"));
        Files.writeString(indexFile, json.writeValueAsString(indexPayload));

        return writeDescriptor(descriptorPath, dataFile, day, includeMagnet);
    }

    private WrittenPkg writeDescriptor(String descriptorPath, Path dataFile, LocalDate day, boolean includeMagnet)
            throws IOException {
        long size = Files.size(dataFile);
        String sha256 = HexFormat.of().formatHex(FileOperations.digest(dataFile));
        String infoHash = null;
        String magnet = null;
        if (includeMagnet) {
            var torrent = TorrentJobs.create(dataFile, 256 * 1024, "FreeQuantDB");
            infoHash = torrent.identity();
            magnet = "magnet:?xt=urn:btih:" + infoHash + "&dn=" + dataFile.getFileName();
        }
        var payload = new LinkedHashMap<String, Object>();
        payload.put("start_date", day.toString());
        payload.put("end_date", day.toString());
        payload.put("rows", 1);
        payload.put("instruments", 1);
        payload.put("data_days", 1);
        payload.put("size_bytes", size);
        payload.put("sha256", sha256);
        if (magnet != null) payload.put("magnet", magnet);
        payload.put("daily_rows", Map.of(day.toString(), 1));

        Path descFile = root.resolve("catalog/" + descriptorPath);
        Files.createDirectories(descFile.getParent());
        Files.writeString(descFile, json.writeValueAsString(payload));
        return new WrittenPkg(descriptorPath, dataFile, sha256, infoHash, infoHash != null ? infoHash : "sha256-" + sha256);
    }

    @Test
    void adoptionOrderChecksDaysThenOtherThenMonthsThenYears() {
        var paths = new ArrayList<>(List.of(
                "cn/index/base/1m/2014/2014.parquet.json",
                "cn/stock/base/1d/2026/01/202601.parquet.json",
                "cn/stock/base/1d/2026/12/20261227.parquet.json",
                "cn/custom/meta/snapshot.parquet.json",
                "cn/stock/base/1d/2025/2025.parquet.json",
                "cn/stock/base/1m/2026/12/20261228.parquet.json",
                "cn/etf/base/1d/2026/11/202611.parquet.json",
                "cn/etf/base/1d/2026/12/20261228.parquet.json"
        ));
        paths.sort(LocalPackageAdoption::compareAdoptionOrder);
        assertEquals(List.of(
                "cn/etf/base/1d/2026/12/20261228.parquet.json",
                "cn/stock/base/1m/2026/12/20261228.parquet.json",
                "cn/stock/base/1d/2026/12/20261227.parquet.json",
                "cn/custom/meta/snapshot.parquet.json",
                "cn/etf/base/1d/2026/11/202611.parquet.json",
                "cn/stock/base/1d/2026/01/202601.parquet.json",
                "cn/stock/base/1d/2025/2025.parquet.json",
                "cn/index/base/1m/2014/2014.parquet.json"
        ), paths);
    }

    private int activeCount(String scope) throws Exception {
        try (var conn = DriverManager.getConnection("jdbc:sqlite:" + db);
             var stmt = conn.prepareStatement("SELECT COUNT(*) FROM active WHERE scope=?")) {
            stmt.setString(1, scope);
            try (var rs = stmt.executeQuery()) {
                return rs.next() ? rs.getInt(1) : 0;
            }
        }
    }
}
