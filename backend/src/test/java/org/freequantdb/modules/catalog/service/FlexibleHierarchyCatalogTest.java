package org.freequantdb.modules.catalog.service;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.model.InventoryRevisions;
import org.freequantdb.modules.market.service.MarketDefinitions;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;
import org.freequantdb.modules.workbench.service.CalendarEvidence;
import org.freequantdb.modules.workbench.service.LocalCatalogScan;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FlexibleHierarchyCatalogTest {
    private final ObjectMapper json = new ObjectMapper();

    private Map<String, Object> datasetDoc(String name, String kind, String frequency) {
        var doc = new LinkedHashMap<String, Object>();
        doc.put("schema_version", 6);
        doc.put("name", name);
        doc.put("fields", List.of("id", "value"));
        if (kind != null) doc.put("kind", kind);
        if (frequency != null) doc.put("frequency", frequency);
        return doc;
    }

    private Map<String, Object> yearPkgDoc(int year) {
        String start = String.format("%04d-01-01", year);
        String end = String.format("%04d-12-31", year);
        return Map.of(
                "start_date", start,
                "end_date", end,
                "rows", 1,
                "data_days", 1,
                "size_bytes", 128,
                "daily_rows", Map.of(start, 1));
    }

    @Test
    void supportsArbitraryDepthsMixedSiblingsAndParentChildDatasets(@TempDir Path root) throws Exception {
        List<String> scopes = List.of(
                "global",
                "cn/macro/gdp",
                "cn/stock",
                "cn/stock/base/1d",
                "cn/stock/info/dragon_tiger",
                "cn/stock/info/event",
                "cn/stock/info/industry/sws_2021",
                "cn/index/info/constituent/300/member",
                "cn/index/info/constituent/300/weight",
                "alt/weather/station/cn/beijing/daily/raw");
        List<String> datasetPaths = new ArrayList<>();
        List<String> packagePaths = new ArrayList<>();
        Path catalog = root.resolve("catalog");
        for (String scope : scopes) {
            String indexRel = scope + "/index.json";
            String pkgRel = scope + "/2025/2025.parquet.json";
            datasetPaths.add(indexRel);
            packagePaths.add(pkgRel);
            Path indexFile = catalog.resolve(indexRel);
            Path pkgFile = catalog.resolve(pkgRel);
            Files.createDirectories(pkgFile.getParent());
            String kind = scope.endsWith("event") ? "event" : null;
            String freq = scope.endsWith("1d") ? "1d" : null;
            json.writeValue(indexFile.toFile(), datasetDoc(scope, kind, freq));
            json.writeValue(pkgFile.toFile(), yearPkgDoc(2025));
        }
        var rootIndex = Map.of(
                "schema_version", 6,
                "datasets", datasetPaths,
                "packages", packagePaths);
        json.writeValue(catalog.resolve("index.json").toFile(), rootIndex);

        // Validate root manifest accepts all 1..7-level scopes and parent+child datasets.
        assertDoesNotThrow(() -> CatalogManifest.root(rootIndex));

        // Verify structural scope extraction for every depth.
        for (String scope : scopes) {
            String pkgRel = scope + "/2025/2025.parquet.json";
            assertEquals(scope, CatalogManifest.scopeOfPackage(pkgRel));
            assertEquals(scope, LocalCatalogFiles.scopeOf(pkgRel));
            assertEquals(Map.of("scope", scope), CatalogManifest.identity(scope));
        }

        // Verify parent dataset paths() NEVER leaks child dataset packages.
        assertEquals(List.of("cn/stock/2025/2025.parquet.json"),
                LocalCatalogFiles.paths(root, "cn/stock", ".parquet.json"));
        assertEquals(List.of("cn/stock/info/dragon_tiger/2025/2025.parquet.json"),
                LocalCatalogFiles.paths(root, "cn/stock/info/dragon_tiger", ".parquet.json"));

        // Full LocalCatalogScan groups every package strictly under its owning dataset.
        var jobs = new AsyncOperations();
        var files = new LocalCatalogFiles(json, new CatalogSyncPolicy(), jobs);
        var evidence = mock(CalendarEvidence.class);
        when(evidence.inspectPackage(any(), any(), any(), anyBoolean(), anyBoolean(), anyBoolean(), anyBoolean(), anyBoolean()))
                .thenAnswer(call -> call.getArgument(2));
        var scan = new LocalCatalogScan(files, evidence, new MarketDefinitions(json), jobs,
                new CatalogTransactions(json), null);
        try {
            var scanned = scan.scan(Map.of("root", root.toString(), "readonly", true));
            @SuppressWarnings("unchecked")
            var datasets = (List<Map<String, Object>>) scanned.get("datasets");
            @SuppressWarnings("unchecked")
            var packages = (List<Map<String, Object>>) scanned.get("packages");
            assertEquals(scopes.size(), datasets.size());
            assertEquals(scopes.size(), packages.size());
            for (var pkg : packages) {
                String path = (String) pkg.get("path");
                String scope = (String) pkg.get("scope");
                assertEquals(scope + "/2025/2025.parquet.json", path);
            }
            // Parent-only scan returns ONLY cn/stock and its own package.
            var parentScan = scan.scan(Map.of("root", root.toString(), "readonly", true, "scope", "cn/stock"));
            @SuppressWarnings("unchecked")
            var parentPkgs = (List<Map<String, Object>>) parentScan.get("packages");
            assertEquals(1, parentPkgs.size());
            assertEquals("cn/stock/2025/2025.parquet.json", parentPkgs.get(0).get("path"));
        } finally {
            // Shutdown pool cleanly.
            var method = LocalCatalogScan.class.getDeclaredMethod("close");
            method.setAccessible(true);
            method.invoke(scan);
        }
    }

    @Test
    void resolvesFlatLabelsFullPathOverridesFallbackAndLegacyGroupedFormat() {
        var flatInput = new LinkedHashMap<String, Object>();
        flatInput.put("cn", "中国");
        flatInput.put("stock", "股票");
        flatInput.put("index", "指数");
        flatInput.put("etf", "ETF");
        flatInput.put("lof", "LOF");
        flatInput.put("info", "信息");
        flatInput.put("weight", "权重");
        flatInput.put("industry", "行业分类");
        flatInput.put("dragon_tiger", "龙虎榜");
        flatInput.put("cn/index/info/weight", "指数成分权重");
        flatInput.put("cn/etf/info/weight", "ETF组合权重");
        flatInput.put("cn/lof/info/weight", "LOF组合权重");
        flatInput.put("cn/stock/info/industry/sws_2021", "申万行业2021");

        var flat = CatalogManifest.normalizeLabels(flatInput);
        assertEquals(Map.of(
                "cn", "中国",
                "cn/etf", "ETF",
                "cn/etf/info", "信息",
                "cn/etf/info/weight", "ETF组合权重"),
                CatalogManifest.resolvePathLabels("cn/etf/info/weight", flat));
        assertEquals(Map.of(
                "cn", "中国",
                "cn/index", "指数",
                "cn/index/info", "信息",
                "cn/index/info/weight", "指数成分权重"),
                CatalogManifest.resolvePathLabels("cn/index/info/weight", flat));
        assertEquals(Map.of(
                "cn", "中国",
                "cn/stock", "股票",
                "cn/stock/info", "信息",
                "cn/stock/info/dragon_tiger", "龙虎榜"),
                CatalogManifest.resolvePathLabels("cn/stock/info/dragon_tiger", flat));
        assertEquals(Map.of(
                "cn", "中国",
                "cn/stock", "股票",
                "cn/stock/info", "信息",
                "cn/stock/info/industry", "行业分类",
                "cn/stock/info/industry/sws_2021", "申万行业2021"),
                CatalogManifest.resolvePathLabels("cn/stock/info/industry/sws_2021", flat));
        // Unmapped node omitted so caller keeps raw name.
        assertEquals(Map.of(), CatalogManifest.resolvePathLabels("unknown_root/sub_node", flat));

        // Legacy grouped format converted cleanly at read boundary.
        var legacy = Map.of(
                "market", Map.of("cn", "中国"),
                "asset", Map.of("stock", "股票"),
                "data_type", Map.of("base", "行情"),
                "frequency", Map.of("1d", "日K"));
        var normalizedLegacy = CatalogManifest.normalizeLabels(legacy);
        assertEquals("日K", normalizedLegacy.get("1d"));
        assertEquals(Map.of(
                "cn", "中国",
                "cn/stock", "股票",
                "cn/stock/base", "行情",
                "cn/stock/base/1d", "日K"),
                CatalogManifest.resolvePathLabels("cn/stock/base/1d", normalizedLegacy));

        // Mixed flat + grouped rejected.
        assertThrows(IllegalArgumentException.class, () -> CatalogManifest.normalizeLabels(Map.of(
                "cn", "中国",
                "market", Map.of("us", "美国"))));
        // Unknown group rejected.
        assertThrows(IllegalArgumentException.class, () -> CatalogManifest.normalizeLabels(Map.of(
                "custom_group", Map.of("cn", "中国"))));
    }

    @Test
    void isolatesLabelsPerPublicationSource(@TempDir Path root) throws Exception {
        Path catalog = root.resolve("catalog");
        Path state = root.resolve(".state/catalog");
        Files.createDirectories(catalog.resolve("source_a/data"));
        Files.createDirectories(catalog.resolve("source_b/data"));
        Files.createDirectories(state);
        json.writeValue(catalog.resolve("source_a/data/index.json").toFile(), datasetDoc("A", null, null));
        json.writeValue(catalog.resolve("source_b/data/index.json").toFile(), datasetDoc("B", null, null));
        // Primary/local labels.json defines "data": "本地数据"
        json.writeValue(catalog.resolve("labels.json").toFile(), Map.of("data", "本地数据"));
        // Source A has its own catalog_labels stored in sync.json (must NOT affect source B!)
        json.writeValue(state.resolve("sync.json").toFile(), Map.of("files", Map.of(
                "source_a/data/index.json", Map.of(
                        "source", "https://source-a.example/catalog/index.json",
                        "digest", "0".repeat(64),
                        "hidden", false,
                        "catalog_labels", Map.of("source_a", "甲源", "source_a/data", "甲源数据")),
                "source_b/data/index.json", Map.of(
                        "source", "https://primary.example/catalog/index.json",
                        "digest", "1".repeat(64),
                        "hidden", false))));
        var files = new LocalCatalogFiles(json, new CatalogSyncPolicy(), new AsyncOperations());
        var rows = files.indexes(root, "https://primary.example/catalog/index.json", new ArrayList<>());
        var byScope = new LinkedHashMap<String, Map<String, Object>>();
        for (var row : rows) byScope.put((String) row.get("scope"), row);
        assertEquals(Map.of("source_a", "甲源", "source_a/data", "甲源数据"),
                byScope.get("source_a/data").get("labels"));
        assertEquals(Map.of("source_b/data", "本地数据"),
                byScope.get("source_b/data").get("labels"));
    }

    @Test
    void rejectsPathTraversalAndIllegalScopes() {
        for (String bad : List.of(
                "",
                "/",
                "/cn/stock",
                "cn/stock/",
                "cn//stock",
                "../secret",
                "cn/../stock",
                "cn/./stock",
                "cn\\stock",
                "cn:stock",
                "CN/stock",
                "a/b/c/d/e/f/g/h/i/j/k/l/m/n/o/p/q")) { // 17 segments > MAX_SCOPE_DEPTH=16
            assertThrows(IllegalArgumentException.class, () -> CatalogManifest.validateScope(bad), "Should reject: " + bad);
        }
        assertThrows(IllegalArgumentException.class, () -> CatalogManifest.datasetIdentity("/index.json"));
        assertThrows(IllegalArgumentException.class, () -> CatalogManifest.datasetIdentity("index.json"));
        assertThrows(IllegalArgumentException.class, () -> CatalogManifest.scopeOfPackage("cn/stock/202501/202501.parquet.json"));
        assertThrows(IllegalArgumentException.class, () -> CatalogManifest.scopeOfPackage("2025/2025.parquet.json"));
    }

    @Test
    void marketMinuteIndexRuleDoesNotTreatArbitraryPathsAsMarketDatasets() throws Exception {
        var market = new MarketDefinitions(json);
        // Existing built-in cn/stock/base/1m works even without explicit frequency field.
        var builtin = Map.<String, Object>of(
                "scope", "cn/stock/base/1m",
                "instrument_column", "instrument",
                "time_column", "datetime",
                "fields", List.copyOf(market.columns("1m", "stock", false).keySet()));
        assertTrue(market.usesMinuteIndex(builtin));

        // Third-party dataset named "1m" with arbitrary path is NOT inferred as a market dataset.
        var custom = Map.<String, Object>of(
                "scope", "thirdparty/sensors/1m",
                "instrument_column", "instrument",
                "time_column", "datetime",
                "fields", List.copyOf(market.columns("1m", "stock", false).keySet()));
        assertFalse(market.usesMinuteIndex(custom));
    }

    @Test
    void migratesLegacySqliteDatabaseWithScopeColumnIdempotently(@TempDir Path dir) throws Exception {
        Path db = dir.resolve("index.sqlite3");
        // Create legacy schema WITHOUT scope column.
        try (var conn = DriverManager.getConnection("jdbc:sqlite:" + db);
             var stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE entries(hash TEXT PRIMARY KEY, dataset TEXT, frequency TEXT, "
                    + "day TEXT, version INTEGER, body TEXT NOT NULL, UNIQUE(dataset,frequency,day,version))");
            stmt.execute("CREATE TABLE active(dataset TEXT,frequency TEXT,day TEXT,hash TEXT,"
                    + "verified_at TEXT,mtime_ns INTEGER,size INTEGER,PRIMARY KEY(dataset,frequency,day))");
            stmt.execute("INSERT INTO entries VALUES('" + "a".repeat(40) + "','cn/stock/base','1d','2025-01-02',1,"
                    + "'{\"file\":\"data/cn/stock/base/1d/2025/2025.parquet\",\"start_date\":\"2025-01-01\",\"end_date\":\"2025-12-31\"}')");
            stmt.execute("INSERT INTO active VALUES('cn/stock/base','1d','2025-01-02','" + "a".repeat(40) + "','2025-01-02T00:00:00Z',1,100)");
            stmt.execute("INSERT INTO entries VALUES('" + "b".repeat(40) + "','global','','2025-01-02',1,"
                    + "'{\"file\":\"data/global/2025/2025.parquet\",\"start_date\":\"2025-01-01\",\"end_date\":\"2025-12-31\"}')");
            stmt.execute("INSERT INTO active VALUES('global','','2025-01-02','" + "b".repeat(40) + "','2025-01-02T00:00:00Z',2,200)");
        }
        SqliteAccess.initialize(db.toString());
        // Idempotent second run.
        SqliteAccess.initialize(db.toString());
        var inventory = new InventoryQueryStorage(json, new InventoryRevisions());
        var legacyActive = inventory.activeEvidenceByScope(db, "cn/stock/base/1d");
        assertTrue(legacyActive.containsKey("a".repeat(40)));
        var globalActive = inventory.activeEvidenceByScope(db, "global");
        assertTrue(globalActive.containsKey("b".repeat(40)));
    }

    @Test
    void readsExistingProductionCatalogIfPresent() throws Exception {
        Path prod = Path.of("/home/quant/colorful-data/FreeQuantDB-production");
        if (!Files.isRegularFile(prod.resolve("catalog/index.json"))) return;
        var files = new LocalCatalogFiles(json, new CatalogSyncPolicy(), new AsyncOperations());
        var rootDoc = files.read(prod, "catalog/index.json");
        assertDoesNotThrow(() -> CatalogManifest.root(rootDoc));
        var issues = new ArrayList<Map<String, Object>>();
        var indexes = files.indexes(prod, "https://raw.githubusercontent.com/FactorMatrix/FreeQuantDB/main/catalog", issues);
        assertTrue(issues.isEmpty(), "Unexpected issues: " + issues);
        assertEquals(22, indexes.size());
        // Verify legacy grouped labels.json normalized into prefix-path labels.
        var stockDaily = indexes.stream()
                .filter(i -> "cn/stock/base/1d".equals(i.get("scope")))
                .findFirst().orElseThrow();
        @SuppressWarnings("unchecked")
        var labels = (Map<String, String>) stockDaily.get("labels");
        assertEquals("中国", labels.get("cn"));
        assertEquals("股票", labels.get("cn/stock"));
        assertEquals("行情", labels.get("cn/stock/base"));
        assertEquals("日K", labels.get("cn/stock/base/1d"));
    }
}
