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
import org.freequantdb.modules.storage.service.LocalCatalogScan;
import org.freequantdb.modules.storage.service.PackageEvidenceInspector;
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
        var evidence = mock(PackageEvidenceInspector.class);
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
    void resolvesFlatSegmentLabelsConsistentlyAndRejectsLegacyOrPathKeys() throws Exception {
        Path repoRoot = Path.of("..").toRealPath();
        var repoLabels = json.readValue(repoRoot.resolve("catalog/labels.json").toFile(), Map.class);
        var flat = CatalogManifest.normalizeLabels(repoLabels);

        // Verify all 8 canonical examples from the unified flat segment mapping spec.
        Map<String, String> expectedDisplayPaths = new LinkedHashMap<>();
        expectedDisplayPaths.put("cn/stock/base/1m", "中国 / 股票 / 行情 / 分钟K");
        expectedDisplayPaths.put("cn/stock/base/1d", "中国 / 股票 / 行情 / 日K");
        expectedDisplayPaths.put("cn/stock/info/event", "中国 / 股票 / 信息 / 事件");
        expectedDisplayPaths.put("crypto/binance/spot/base/1m", "数字货币 / 币安 / 现货 / 行情 / 分钟K");
        expectedDisplayPaths.put("crypto/binance/future/base/1h", "数字货币 / 币安 / 期货 / 行情 / 小时K");
        expectedDisplayPaths.put("crypto/binance/future/mark_price/1m", "数字货币 / 币安 / 期货 / 标记价格 / 分钟K");
        expectedDisplayPaths.put("crypto/binance/future/funding_rate", "数字货币 / 币安 / 期货 / 资金费率");
        expectedDisplayPaths.put("crypto/okx/spot/base/1m", "数字货币 / okx / 现货 / 行情 / 分钟K");

        for (var entry : expectedDisplayPaths.entrySet()) {
            String scope = entry.getKey();
            var resolved = CatalogManifest.resolvePathLabels(scope, flat);
            String rendered = java.util.Arrays.stream(scope.split("/", -1))
                    .map(part -> resolved.getOrDefault(part, part))
                    .collect(java.util.stream.Collectors.joining(" / "));
            assertEquals(entry.getValue(), rendered, "Mismatch for scope: " + scope);
        }

        // Exact segment matching only (no substring replacement) and unmapped nodes keep raw name.
        assertEquals(Map.of(), CatalogManifest.resolvePathLabels("unknown_root/stock_v2/sub_node", flat));
        // Repeated segment name anywhere in any depth uses the exact same display name.
        assertEquals(Map.of("cn", "中国", "future", "期货", "1m", "分钟K"),
                CatalogManifest.resolvePathLabels("cn/a/b/future/c/1m", flat));

        // Legacy grouped dictionaries are rejected.
        assertThrows(IllegalArgumentException.class, () -> CatalogManifest.normalizeLabels(Map.of(
                "market", Map.of("cn", "中国"),
                "asset", Map.of("stock", "股票"))));
        // Full-path keys containing '/' are rejected.
        assertThrows(IllegalArgumentException.class, () -> CatalogManifest.normalizeLabels(Map.of(
                "crypto/binance/future", "合约")));
        // Mixed flat + grouped rejected.
        assertThrows(IllegalArgumentException.class, () -> CatalogManifest.normalizeLabels(Map.of(
                "cn", "中国",
                "market", Map.of("us", "美国"))));
        // Blank display value rejected.
        assertThrows(IllegalArgumentException.class, () -> CatalogManifest.normalizeLabels(Map.of(
                "cn", "   ")));
        // Non-string value rejected.
        assertThrows(IllegalArgumentException.class, () -> CatalogManifest.normalizeLabels(Map.of(
                "cn", 123)));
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
                        "catalog_labels", Map.of("source_a", "甲源", "data", "甲源数据")),
                "source_b/data/index.json", Map.of(
                        "source", "https://primary.example/catalog/index.json",
                        "digest", "1".repeat(64),
                        "hidden", false))));
        var files = new LocalCatalogFiles(json, new CatalogSyncPolicy(), new AsyncOperations());
        var rows = files.indexes(root, "https://primary.example/catalog/index.json", new ArrayList<>());
        var byScope = new LinkedHashMap<String, Map<String, Object>>();
        for (var row : rows) byScope.put((String) row.get("scope"), row);
        assertEquals(Map.of("source_a", "甲源", "data", "甲源数据"),
                byScope.get("source_a/data").get("labels"));
        assertEquals(Map.of("data", "本地数据"),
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
    void stampsV2SchemaVersionAndRejectsNewerSchemaVersions(@TempDir Path dir) throws Exception {
        Path db = dir.resolve("canonical.sqlite3");
        // Pre-versioned (user_version=0) DB that already obeys canonical v2 scope-only format.
        try (var conn = DriverManager.getConnection("jdbc:sqlite:" + db);
             var stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE entries(hash TEXT PRIMARY KEY, scope TEXT NOT NULL, "
                    + "day TEXT NOT NULL, version INTEGER NOT NULL, body TEXT NOT NULL, UNIQUE(scope,day,version))");
            stmt.execute("CREATE TABLE active(scope TEXT NOT NULL, day TEXT NOT NULL, hash TEXT NOT NULL, "
                    + "verified_at TEXT, mtime_ns INTEGER, size INTEGER, PRIMARY KEY(scope,day))");
            stmt.execute("INSERT INTO entries VALUES('" + "a".repeat(40) + "','cn/stock/base/1d','2025-01-02',1,"
                    + "'{\"scope\":\"cn/stock/base/1d\",\"file\":\"data/cn/stock/base/1d/2025/2025.parquet\","
                    + "\"start_date\":\"2025-01-01\",\"end_date\":\"2025-12-31\"}')");
            stmt.execute("INSERT INTO active VALUES('cn/stock/base/1d','2025-01-02','" + "a".repeat(40)
                    + "','2025-01-02T00:00:00Z',1,100)");
        }
        SqliteAccess.initialize(db.toString());
        SqliteAccess.initialize(db.toString());
        // Must preserve canonical records in-place and stamp PRAGMA user_version = 2 without backup.
        try (var files = Files.list(dir)) {
            assertTrue(files.noneMatch(p -> p.getFileName().toString().contains(".legacy-")));
        }
        var inventory = new InventoryQueryStorage(json, new InventoryRevisions());
        assertTrue(inventory.activeEvidenceByScope(db, "cn/stock/base/1d").containsKey("a".repeat(40)));
        try (var conn = DriverManager.getConnection("jdbc:sqlite:" + db);
             var stmt = conn.createStatement();
             var rs = stmt.executeQuery("PRAGMA user_version")) {
            assertTrue(rs.next());
            assertEquals(SqliteAccess.SCHEMA_VERSION, rs.getInt(1));
        }

        // Future schema version (> SCHEMA_VERSION) must be rejected explicitly without modifying the DB.
        Path futureDb = dir.resolve("future.sqlite3");
        try (var conn = DriverManager.getConnection("jdbc:sqlite:" + futureDb);
             var stmt = conn.createStatement()) {
            stmt.execute("PRAGMA user_version = 99");
            stmt.execute("CREATE TABLE marker(id INTEGER PRIMARY KEY)");
        }
        var err = assertThrows(IllegalArgumentException.class, () -> SqliteAccess.initialize(futureDb.toString()));
        assertTrue(err.getMessage().contains("Unsupported index.sqlite3 schema version 99"), err.getMessage());
        try (var files = Files.list(dir)) {
            assertTrue(files.noneMatch(p -> p.getFileName().toString().startsWith("future.sqlite3.legacy-")));
        }
    }

    @Test
    void descendantScopesRecursivelyDiscoversArbitraryDepthDatasets() throws Exception {
        Path repoRoot = Path.of("..").toRealPath();
        if (!Files.isRegularFile(repoRoot.resolve("catalog/index.json"))) return;
        var files = new LocalCatalogFiles(json, new CatalogSyncPolicy(), new AsyncOperations());
        var cryptoScopes = files.descendantScopes(repoRoot, "crypto");
        assertEquals(13, cryptoScopes.size());
        assertTrue(cryptoScopes.contains("crypto/binance/spot/base/1m"));
        assertTrue(cryptoScopes.contains("crypto/binance/future/funding_rate"));
        assertTrue(cryptoScopes.contains("crypto/binance/future/info/event"));
        var cnStock = files.descendantScopes(repoRoot, "cn/stock");
        assertTrue(cnStock.contains("cn/stock/base/1d"));
        assertTrue(cnStock.contains("cn/stock/info/event"));
    }

    @Test
    void descendantScopesDiscoversNumericDirectorySegmentsAndDistinguishesArchives(@TempDir Path root) throws Exception {
        var files = new LocalCatalogFiles(json, new CatalogSyncPolicy(), new AsyncOperations());
        String datasetJson = """
                {"schema_version":6,"name":"Constituent","fields":["instrument","date","weight"],
                 "instrument_column":"instrument","time_column":"date"}
                """;
        String pkgJson = """
                {"start_date":"2025-01-01","end_date":"2025-12-31","rows":1,"data_days":1,
                 "size_bytes":100,"daily_rows":{"2025-01-02":1}}
                """;
        // Parent dataset with year archive AND nested numeric segment dataset cn/stock/info/constituent/2000/member
        Path parent = root.resolve("catalog/cn/stock/info/constituent");
        Files.createDirectories(parent.resolve("2025"));
        Files.writeString(parent.resolve("index.json"), datasetJson);
        Files.writeString(parent.resolve("2025/2025.parquet.json"), pkgJson);

        Path member = parent.resolve("2000/member");
        Files.createDirectories(member.resolve("2025/01"));
        Files.writeString(member.resolve("index.json"), datasetJson);
        Files.writeString(member.resolve("2025/01/20250102.parquet.json"), pkgJson);

        // Pure numeric leaf dataset cn/stock/info/constituent/2000/300
        Path leaf = parent.resolve("2000/300");
        Files.createDirectories(leaf);
        Files.writeString(leaf.resolve("index.json"), datasetJson);

        // Symlink inside catalog must never be followed
        Path outside = root.resolve("outside");
        Files.createDirectories(outside);
        Files.writeString(outside.resolve("index.json"), datasetJson);
        try {
            Files.createSymbolicLink(parent.resolve("2000/escaped"), outside);
        } catch (UnsupportedOperationException | java.io.IOException ignored) {
            // Symlinks may be disallowed on restricted filesystems.
        }

        var scopes = files.descendantScopes(root, "cn/stock/info");
        assertEquals(List.of(
                "cn/stock/info/constituent",
                "cn/stock/info/constituent/2000/300",
                "cn/stock/info/constituent/2000/member"), scopes);

        // Archive paths belong strictly to their owning dataset
        assertEquals(List.of("cn/stock/info/constituent/2025/2025.parquet.json"),
                LocalCatalogFiles.paths(root, "cn/stock/info/constituent", ".parquet.json"));
        assertEquals(List.of("cn/stock/info/constituent/2000/member/2025/01/20250102.parquet.json"),
                LocalCatalogFiles.paths(root, "cn/stock/info/constituent/2000/member", ".parquet.json"));
    }

    @Test
    void rebuildsUnsupportedLegacySqliteSafelyWithoutTouchingRawDataOrBtMetadata(@TempDir Path root) throws Exception {
        // Place synthetic raw data, catalog, .btmeta and .fastresume artifacts that must never be touched.
        Path parquet = root.resolve("data/cn/stock/base/1d/2025/2025.parquet");
        Path catalogPkg = root.resolve("catalog/cn/stock/base/1d/2025/2025.parquet.json");
        Path btmeta = root.resolve(".state/torrents/a".repeat(1) + "0".repeat(39) + ".btmeta");
        Path fastresume = root.resolve(".state/torrents/a" + "0".repeat(39) + ".fastresume");
        for (Path p : List.of(parquet, catalogPkg, btmeta, fastresume)) {
            Files.createDirectories(p.getParent());
            Files.writeString(p, "preserve:" + p.getFileName());
        }

        // Verify every unsupported legacy DB variant is backed up & cleanly rebuilt to v2.
        Map<String, String> legacyCases = new LinkedHashMap<>();
        legacyCases.put("legacy-columns", """
                CREATE TABLE entries(hash TEXT PRIMARY KEY, dataset TEXT, frequency TEXT,
                    day TEXT, version INTEGER, body TEXT NOT NULL);
                CREATE TABLE active(dataset TEXT, frequency TEXT, day TEXT, hash TEXT,
                    verified_at TEXT, mtime_ns INTEGER, size INTEGER);
                INSERT INTO entries VALUES('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','cn/stock/base','1d','2025-01-02',1,'{"magnet":"m1"}');
                """);
        legacyCases.put("legacy-entry-json", """
                CREATE TABLE entries(hash TEXT PRIMARY KEY, scope TEXT NOT NULL, day TEXT NOT NULL, version INTEGER NOT NULL, body TEXT NOT NULL);
                INSERT INTO entries VALUES('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','cn/stock/base/1d','2025-01-02',1,
                    '{"scope":"cn/stock/base/1d","dataset":"cn/stock/base","frequency":"1d"}');
                """);
        legacyCases.put("legacy-parent-dataset", """
                CREATE TABLE datasets(id TEXT PRIMARY KEY, body TEXT NOT NULL);
                INSERT INTO datasets VALUES('cn/stock/base','{"id":"cn/stock/base","frequencies":["1d","1m"]}');
                """);
        legacyCases.put("legacy-subscription", """
                CREATE TABLE subscriptions(id TEXT PRIMARY KEY, body TEXT, next_run REAL DEFAULT 0);
                INSERT INTO subscriptions VALUES('cn/stock/base/1d','{"dataset":"cn/stock/base","frequency":"1d","download":true}',10);
                """);
        legacyCases.put("legacy-task", """
                CREATE TABLE tasks(id TEXT PRIMARY KEY, body TEXT NOT NULL, status TEXT);
                INSERT INTO tasks VALUES('t1','{"kind":"day","entry":{"dataset":"cn/stock/base","frequency":"1d"}}','queued');
                """);

        for (var entry : legacyCases.entrySet()) {
            Path stateDir = root.resolve(".state/" + entry.getKey());
            Files.createDirectories(stateDir);
            Path db = stateDir.resolve("index.sqlite3");
            try (var conn = DriverManager.getConnection("jdbc:sqlite:" + db);
                 var stmt = conn.createStatement()) {
                for (String sql : entry.getValue().split(";")) {
                    if (!sql.isBlank()) stmt.execute(sql.trim());
                }
            }
            SqliteAccess.initialize(db.toString());

            // Must create a timestamped backup file of the unsupported legacy DB.
            try (var files = Files.list(stateDir)) {
                long backups = files.filter(p -> p.getFileName().toString().startsWith("index.sqlite3.legacy-")
                        && p.getFileName().toString().endsWith(".bak")).count();
                assertEquals(1, backups, "Expected backup for case " + entry.getKey());
            }

            // Rebuilt DB must be clean v2 with canonical scope columns and user_version = 2.
            try (var conn = DriverManager.getConnection("jdbc:sqlite:" + db);
                 var stmt = conn.createStatement()) {
                try (var rs = stmt.executeQuery("PRAGMA user_version")) {
                    assertTrue(rs.next());
                    assertEquals(SqliteAccess.SCHEMA_VERSION, rs.getInt(1), entry.getKey());
                }
                for (String table : List.of("entries", "active")) {
                    var cols = new java.util.HashSet<String>();
                    try (var info = stmt.executeQuery("PRAGMA table_info(" + table + ")")) {
                        while (info.next()) cols.add(info.getString("name"));
                    }
                    assertTrue(cols.contains("scope"), entry.getKey() + ":" + table);
                    assertFalse(cols.contains("dataset"), entry.getKey() + ":" + table);
                    assertFalse(cols.contains("frequency"), entry.getKey() + ":" + table);
                }
                try (var rs = stmt.executeQuery("SELECT COUNT(*) FROM entries")) {
                    assertTrue(rs.next());
                    assertEquals(0, rs.getInt(1), entry.getKey());
                }
            }
        }

        // Verify raw data, catalog, .btmeta and .fastresume are completely untouched.
        for (Path p : List.of(parquet, catalogPkg, btmeta, fastresume)) {
            assertEquals("preserve:" + p.getFileName(), Files.readString(p));
        }
    }

    @Test
    void readsExistingRepoCatalogWithFlatSegmentLabels() throws Exception {
        Path repoRoot = Path.of("..").toRealPath();
        if (!Files.isRegularFile(repoRoot.resolve("catalog/index.json"))) return;
        var files = new LocalCatalogFiles(json, new CatalogSyncPolicy(), new AsyncOperations());
        var rootDoc = files.read(repoRoot, "catalog/index.json");
        assertDoesNotThrow(() -> CatalogManifest.root(rootDoc));
        var issues = new ArrayList<Map<String, Object>>();
        var indexes = files.indexes(repoRoot, null, issues);
        assertTrue(issues.isEmpty(), "Unexpected issues: " + issues);
        assertTrue(indexes.size() >= 35);
        var stockDaily = indexes.stream()
                .filter(i -> "cn/stock/base/1d".equals(i.get("scope")))
                .findFirst().orElseThrow();
        @SuppressWarnings("unchecked")
        var labels = (Map<String, String>) stockDaily.get("labels");
        assertEquals(Map.of("cn", "中国", "stock", "股票", "base", "行情", "1d", "日K"), labels);
    }
}
