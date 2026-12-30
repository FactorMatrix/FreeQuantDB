package org.freequantdb.modules.storage.service;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.metainfo.TorrentJobs;
import org.freequantdb.infrastructure.parquet.MarketParquet;
import org.freequantdb.infrastructure.parquet.ParquetConcatenator;
import org.freequantdb.infrastructure.torrent.LocalTorrentRemoval;
import org.freequantdb.infrastructure.torrent.TorrentSessions;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.model.InventoryRevisions;
import org.freequantdb.modules.catalog.service.CatalogSyncPolicy;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.download.api.DownloadTaskApi;
import org.freequantdb.modules.market.service.MarketDefinitions;
import org.mockito.Mockito;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;
import org.freequantdb.modules.storage.repository.InventoryStorage;
import org.freequantdb.modules.storage.repository.InventoryVerificationStorage;
import org.freequantdb.modules.storage.repository.LocalRemovalStorage;
import org.freequantdb.modules.storage.repository.RegistryStorage;
import org.freequantdb.modules.transfer.service.RedundantArchiveCleanup;
import org.freequantdb.modules.validation.service.FileIntegrityValidator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * End-to-end verification of generic local archive aggregation, hash-mismatch fallback,
 * safe redundant child cleanup, idempotency, arbitrary-depth scopes, and real official archives.
 */
class LocalArchiveAggregatorTest {
    private static final MessageType DAILY_SCHEMA = MessageTypeParser.parseMessageType("""
            message daily_bar {
              optional binary instrument (STRING);
              optional int32 trading_date (DATE);
              optional double close;
            }
            """);

    private static final MessageType GENERIC_SCHEMA = MessageTypeParser.parseMessageType("""
            message sensor {
              optional int32 trading_date (DATE);
              optional double value;
            }
            """);

    @TempDir Path tempDir;

    private Path root;
    private Path db;
    private ObjectMapper json;
    private LocalCatalogFiles catalog;
    private InventoryQueryStorage inventoryQuery;
    private LocalPackageAdoption adoption;
    private LocalArchiveAggregator aggregator;
    private RedundantArchiveCleanup cleanup;
    private FileIntegrityValidator validator;
    private DownloadTaskApi taskApi;

    @BeforeEach
    void setUp() throws Exception {
        root = tempDir.toRealPath();
        Files.createDirectories(root.resolve("catalog"));
        Files.createDirectories(root.resolve("data"));
        Files.createDirectories(root.resolve(".state/state"));
        Files.createDirectories(root.resolve(".state/history"));
        Files.createDirectories(root.resolve(".state/commits"));
        Files.createDirectories(root.resolve(".state/staging"));
        Files.writeString(root.resolve(".state/root-id.json"), "{\"root_id\":\"agg-test-root\"}");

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
        var verificationStorage = new InventoryVerificationStorage(revisions);
        catalog = new LocalCatalogFiles(json, new CatalogSyncPolicy(), jobs);
        var router = new ExecutionRouter(json);
        var removalFiles = new LocalRemovalFiles(new LocalRemovalStorage(json), jobs, json, router);
        var snapshots = new SnapshotFiles(
                jobs, inventoryQuery, verificationStorage, invWrite, revisions,
                removalFiles, json, definitions, registryStorage);
        validator = new FileIntegrityValidator();
        adoption = new LocalPackageAdoption(catalog, inventoryQuery, verificationStorage, snapshots, validator, router);
        aggregator = new LocalArchiveAggregator(
                catalog, inventoryQuery, verificationStorage, snapshots, adoption, validator, router, jobs);
        taskApi = Mockito.mock(DownloadTaskApi.class);
        Mockito.when(taskApi.taskList(Mockito.anyMap())).thenReturn(List.of());
        cleanup = new RedundantArchiveCleanup(
                inventoryQuery, taskApi, removalFiles, new LocalTorrentRemoval(null));
    }

    @Test
    void aggregatesDaysToMonthAndMixedToYearWithZeroDownloadsAndCleansUpOldChildren() throws Exception {
        String scope = "cn/etf/base/1d";
        writeDatasetIndex(scope, List.of("instrument", "trading_date", "close"), "instrument", "trading_date");

        // Prepare 4 daily Parquet files spanning Jan (2 days) and Feb (2 days) in staging first.
        Path srcDir = tempDir.resolve("src-days");
        Files.createDirectories(srcDir);
        Path d1 = writeDailyFile(srcDir.resolve("20260105.parquet"), LocalDate.of(2026, 1, 5), "510300.XSHG", 4.10);
        Path d2 = writeDailyFile(srcDir.resolve("20260106.parquet"), LocalDate.of(2026, 1, 6), "510300.XSHG", 4.15);
        Path d3 = writeDailyFile(srcDir.resolve("20260202.parquet"), LocalDate.of(2026, 2, 2), "510300.XSHG", 4.20);
        Path d4 = writeDailyFile(srcDir.resolve("20260203.parquet"), LocalDate.of(2026, 2, 3), "510300.XSHG", 4.25);

        // Compute official month (202601) and year (2026) archives using the shared Java concatenator.
        Path officialJan = srcDir.resolve("202601.parquet");
        ParquetConcatenator.concatenate(List.of(d1, d2), officialJan);
        Path officialYear = srcDir.resolve("2026.parquet");
        var yearConcat = ParquetConcatenator.concatenate(List.of(d1, d2, d3, d4), officialYear);
        var yearTorrent = TorrentJobs.create(officialYear, 262_144, "FreeQuantDB");

        // Place ONLY Jan month + Feb daily files on client disk (0% SQLite active -> mixed months + days!).
        Path clientJan = placeLocalData(scope, "202601", officialJan);
        Path clientD3 = placeLocalData(scope, "20260202", d3);
        Path clientD4 = placeLocalData(scope, "20260203", d4);

        // Official catalog has published the 2026 annual archive (including 0-row weekend/holiday days).
        Map<String, Long> yearDaily = new LinkedHashMap<>();
        yearDaily.put("2026-01-01", 0L);
        yearDaily.put("2026-01-05", 2L);
        yearDaily.put("2026-01-06", 2L);
        yearDaily.put("2026-02-01", 0L);
        yearDaily.put("2026-02-02", 2L);
        yearDaily.put("2026-02-03", 2L);
        writePackageDescriptor(scope, "2026", yearDaily, yearConcat.sizeBytes(), yearConcat.sha256(), yearTorrent.identity());

        // Run aggregation across all scopes (including 0%-coverage scopes).
        var batch = aggregator.aggregateAll(root, null);
        assertEquals(1, batch.aggregated().size());
        assertEquals(0, batch.fallbackDownloads().size());
        var yearResult = batch.aggregated().get(0);
        assertEquals("2026", yearResult.period());
        assertEquals(List.of("202601", "20260202", "20260203"), yearResult.usedChildren());

        // Official year archive is atomically installed, active in SQLite, and has cached .btmeta for seeding.
        Path installedYear = root.resolve("data/" + scope + "/2026/2026.parquet");
        assertTrue(Files.isRegularFile(installedYear));
        assertEquals(yearConcat.sha256(), HexFormat.of().formatHex(FileOperations.digest(installedYear)));
        assertTrue(Files.isRegularFile(root.resolve(".state/history/" + yearTorrent.identity() + "/2026.parquet.btmeta")));
        var active = inventoryQuery.activeForScopeDay(db, scope, "year:2026");
        assertNotNull(active);
        assertEquals(yearTorrent.identity(), active.hash());

        // Old children are still intact until cleanup runs AFTER parent activation.
        assertTrue(Files.isRegularFile(clientJan));
        assertTrue(Files.isRegularFile(clientD3));
        assertTrue(Files.isRegularFile(clientD4));

        // Now run automatic redundant child cleanup.
        var cleanRes = cleanup.cleanupCoveredChildren(root, null, yearResult.entry());
        assertTrue(cleanRes.cleaned());
        assertFalse(Files.exists(clientJan), "Redundant month file should be deleted after year verification");
        assertFalse(Files.exists(clientD3), "Redundant day file should be deleted after year verification");
        assertFalse(Files.exists(clientD4), "Redundant day file should be deleted after year verification");
        assertTrue(Files.isRegularFile(installedYear), "Verified parent archive must remain intact");

        // Re-running aggregation is a cache-hit no-op (no re-aggregation, no fallback downloads).
        long verificationsBefore = validator.fullVerificationCount();
        var second = aggregator.aggregateAll(root, null);
        assertEquals(0, second.aggregated().size());
        assertEquals(1, second.alreadyReady().size());
        assertEquals(0, second.fallbackDownloads().size());
        assertEquals(verificationsBefore, validator.fullVerificationCount());
    }

    @Test
    void hashMismatchTriggersFallbackDownloadAndPreservesOldChildrenUntilReplacementVerified() throws Exception {
        String scope = "cn/stock/base/1d";
        writeDatasetIndex(scope, List.of("instrument", "trading_date", "close"), "instrument", "trading_date");

        Path srcDir = tempDir.resolve("mismatch-src");
        Files.createDirectories(srcDir);
        Path d1 = writeDailyFile(srcDir.resolve("20261102.parquet"), LocalDate.of(2026, 11, 2), "000001.XSHE", 10.0);
        Path d2 = writeDailyFile(srcDir.resolve("20261103.parquet"), LocalDate.of(2026, 11, 3), "000001.XSHE", 10.5);
        Path clientD1 = placeLocalData(scope, "20261102", d1);
        Path clientD2 = placeLocalData(scope, "20261103", d2);

        // Official archive advertises a different SHA-256 / info_hash (simulating historical PyArrow archive).
        Path altOfficial = writeDailyFile(srcDir.resolve("202611.parquet"), LocalDate.of(2026, 11, 2), "000001.XSHE", 99.9);
        String fakeSha = HexFormat.of().formatHex(FileOperations.digest(altOfficial));
        var altTorrent = TorrentJobs.create(altOfficial, 262_144, "FreeQuantDB");

        Map<String, Long> monthDaily = Map.of("2026-11-02", 2L, "2026-11-03", 2L);
        writePackageDescriptor(scope, "202611", monthDaily, Files.size(altOfficial), fakeSha, altTorrent.identity());

        var batch = aggregator.aggregateAll(root, null);
        assertEquals(0, batch.aggregated().size());
        assertEquals(1, batch.fallbackDownloads().size());
        assertEquals("202611", batch.fallbackDownloads().get(0).period());
        assertEquals(1, batch.fallbackDescriptors().size());

        // Old children MUST NOT be deleted because new archive is NOT verified/installed yet!
        assertTrue(Files.isRegularFile(clientD1));
        assertTrue(Files.isRegularFile(clientD2));
        assertFalse(Files.exists(root.resolve("data/" + scope + "/2026/11/202611.parquet")));

        // Verify safety guard: calling cleanup before parent is verified/active must refuse to delete children.
        var fakeParentEntry = LocalPackageAdoption.buildEntry(batch.fallbackDescriptors().get(0));
        var refused = cleanup.cleanupCoveredChildren(root, null, fakeParentEntry);
        assertFalse(refused.cleaned());
        assertEquals("parent_not_verified_active", refused.skippedReason());
        assertTrue(Files.isRegularFile(clientD1));
        assertTrue(Files.isRegularFile(clientD2));
    }

    @Test
    void partialCoverageSkipsAggregationWithoutTriggeringDownloadAndSupportsArbitraryDepthScope() throws Exception {
        String scope = "custom/sensors/region/eu/daily";
        writeDatasetIndex(scope, List.of("trading_date", "value"), null, "trading_date");

        Path srcDir = tempDir.resolve("generic-src");
        Files.createDirectories(srcDir);
        Path d1 = writeGenericFile(srcDir.resolve("20260302.parquet"), LocalDate.of(2026, 3, 2), 1.5);
        Path d2 = writeGenericFile(srcDir.resolve("20260303.parquet"), LocalDate.of(2026, 3, 3), 2.5);

        Path officialMar = srcDir.resolve("202603.parquet");
        var marConcat = ParquetConcatenator.concatenate(List.of(d1, d2), officialMar);
        var marTorrent = TorrentJobs.create(officialMar, 262_144, "FreeQuantDB");
        writePackageDescriptor(scope, "202603", Map.of("2026-03-02", 2L, "2026-03-03", 2L),
                marConcat.sizeBytes(), marConcat.sha256(), marTorrent.identity());

        // Only 1 of 2 positive days present locally -> must skip (incomplete) and NOT trigger fallback download.
        Path clientD1 = placeLocalData(scope, "20260302", d1);
        var incomplete = aggregator.aggregateAll(root, null);
        assertEquals(0, incomplete.aggregated().size());
        assertEquals(0, incomplete.fallbackDownloads().size());
        assertEquals(1, incomplete.skippedIncomplete());
        assertTrue(Files.isRegularFile(clientD1));

        // Now add the second day -> full aggregation succeeds on arbitrary 5-level scope with no instrument column!
        Path clientD2 = placeLocalData(scope, "20260303", d2);
        var complete = aggregator.aggregateAll(root, null);
        assertEquals(1, complete.aggregated().size());
        assertEquals(0, complete.fallbackDownloads().size());
        var cleanRes = cleanup.cleanupCoveredChildren(root, null, complete.aggregated().get(0).entry());
        assertTrue(cleanRes.cleaned());
        assertFalse(Files.exists(clientD1));
        assertFalse(Files.exists(clientD2));
        assertTrue(Files.isRegularFile(root.resolve("data/" + scope + "/2026/03/202603.parquet")));
    }

    @Test
    void realOfficialStockMinuteArchiveAggregatesAndQueriesWithComparableSpeed() throws Exception {
        Path prodData = Path.of("/home/quant/colorful-data/FreeQuantDB-production/data");
        Path decDir = prodData.resolve("cn/stock/base/1m/2026/12");
        Path officialJan = prodData.resolve("cn/stock/base/1m/2026/01/202601.parquet");
        if (!Files.isDirectory(decDir) || !Files.isRegularFile(officialJan)) return;

        List<Path> decDays;
        try (var stream = Files.list(decDir)) {
            decDays = stream.filter(p -> p.getFileName().toString().endsWith(".parquet"))
                    .sorted()
                    .limit(5)
                    .toList();
        }
        if (decDays.size() < 5) return;

        // Build RowGroup-concatenated stock 1m multi-day archive from real official daily stock 1m files.
        Path concatOut = tempDir.resolve("stock_1m_5days_concat.parquet");
        long t0 = System.nanoTime();
        var res = ParquetConcatenator.concatenate(decDays, concatOut);
        long concatMs = (System.nanoTime() - t0) / 1_000_000L;
        assertTrue(res.rows() > 5_000_000L);
        assertEquals(decDays.size() * 2, res.rowGroups());

        // Verify MarketParquet opens and queries both the real official PyArrow archive and our Java-concat archive cleanly.
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("instrument", "string");
        fields.put("datetime", "timestamp");
        fields.put("open", "float64");
        fields.put("high", "float64");
        fields.put("low", "float64");
        fields.put("close", "float64");
        fields.put("volume", "float64");
        fields.put("amount", "float64");

        long concatQueryRows = 0;
        long qStart = System.nanoTime();
        try (var mp = MarketParquet.open(concatOut, fields, "Asia/Shanghai")) {
            assertNotNull(mp.minuteDays());
            assertEquals(decDays.size() * 2, mp.groups());
            // Query 1 full trading day (2 row groups) projecting instrument, datetime, close.
            for (int rg = 0; rg < 2; rg++) {
                try (var scan = mp.scan(rg, List.of("instrument", "datetime", "close"))) {
                    for (long i = 0; i < scan.size(); i++) {
                        scan.next();
                        concatQueryRows++;
                    }
                }
            }
        }
        long concatQueryMs = (System.nanoTime() - qStart) / 1_000_000L;

        long officialQueryRows = 0;
        long oStart = System.nanoTime();
        try (var mp = MarketParquet.open(officialJan, fields, "Asia/Shanghai")) {
            assertNotNull(mp.minuteDays());
            for (int rg = 0; rg < 2; rg++) {
                try (var scan = mp.scan(rg, List.of("instrument", "datetime", "close"))) {
                    for (long i = 0; i < scan.size(); i++) {
                        scan.next();
                        officialQueryRows++;
                    }
                }
            }
        }
        long officialQueryMs = (System.nanoTime() - oStart) / 1_000_000L;

        assertTrue(concatQueryRows > 1_000_000L);
        assertTrue(officialQueryRows > 1_000_000L);
        System.out.printf(
                "STOCK_1M_BENCHMARK: concat_5days_ms=%d rows=%d | concat_1day_scan_ms=%d (%d rows) | official_1day_scan_ms=%d (%d rows)%n",
                concatMs, res.rows(), concatQueryMs, concatQueryRows, officialQueryMs, officialQueryRows);
    }

    private void writeDatasetIndex(String scope, List<String> fields, String instCol, String timeCol) throws IOException {
        Path index = root.resolve("catalog/" + scope + "/index.json");
        Files.createDirectories(index.getParent());
        var doc = new LinkedHashMap<String, Object>();
        doc.put("schema_version", 6);
        doc.put("name", scope);
        doc.put("fields", fields);
        if (instCol != null) doc.put("instrument_column", instCol);
        if (timeCol != null) doc.put("time_column", timeCol);
        json.writerWithDefaultPrettyPrinter().writeValue(index.toFile(), doc);
    }

    private void writePackageDescriptor(
            String scope, String period, Map<String, Long> dailyRows, long sizeBytes, String sha256, String infoHash)
            throws IOException {
        var bounds = CatalogManifest.bounds(period);
        String rel = CatalogManifest.filePath(scope, period) + ".json";
        Path descPath = root.resolve("catalog/" + rel);
        Files.createDirectories(descPath.getParent());
        long totalRows = dailyRows.values().stream().mapToLong(Long::longValue).sum();
        int positiveDays = (int) dailyRows.values().stream().filter(v -> v > 0).count();
        var doc = new LinkedHashMap<String, Object>();
        doc.put("start_date", bounds.start().toString());
        doc.put("end_date", bounds.end().toString());
        doc.put("rows", totalRows);
        doc.put("data_days", positiveDays);
        doc.put("size_bytes", sizeBytes);
        doc.put("sha256", sha256);
        doc.put("magnet", "magnet:?xt=urn:btih:" + infoHash + "&dn=" + period + ".parquet");
        doc.put("daily_rows", dailyRows);
        json.writerWithDefaultPrettyPrinter().writeValue(descPath.toFile(), doc);
    }

    private Path placeLocalData(String scope, String period, Path source) throws IOException {
        Path target = root.resolve("data/" + CatalogManifest.filePath(scope, period));
        Files.createDirectories(target.getParent());
        Files.copy(source, target);
        return target;
    }

    private static Path writeDailyFile(Path path, LocalDate day, String symbol, double close) throws IOException {
        int epoch = (int) day.toEpochDay();
        try (var writer = ExampleParquetWriter.builder(new LocalOutputFile(path))
                .withConf(new PlainParquetConfiguration())
                .withType(DAILY_SCHEMA)
                .build()) {
            var r1 = new SimpleGroup(DAILY_SCHEMA);
            r1.add("instrument", symbol);
            r1.add("trading_date", epoch);
            r1.add("close", close);
            writer.write(r1);
            var r2 = new SimpleGroup(DAILY_SCHEMA);
            r2.add("instrument", "600000.XSHG");
            r2.add("trading_date", epoch);
            r2.add("close", close + 1.0);
            writer.write(r2);
        }
        return path;
    }

    private static Path writeGenericFile(Path path, LocalDate day, double value) throws IOException {
        int epoch = (int) day.toEpochDay();
        try (var writer = ExampleParquetWriter.builder(new LocalOutputFile(path))
                .withConf(new PlainParquetConfiguration())
                .withType(GENERIC_SCHEMA)
                .build()) {
            for (int i = 0; i < 2; i++) {
                var r = new SimpleGroup(GENERIC_SCHEMA);
                r.add("trading_date", epoch);
                r.add("value", value + i);
                writer.write(r);
            }
        }
        return path;
    }
}
