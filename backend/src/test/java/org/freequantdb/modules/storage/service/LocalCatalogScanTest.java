package org.freequantdb.modules.storage.service;

import org.freequantdb.modules.catalog.service.CatalogSyncPolicy;
import org.freequantdb.modules.catalog.service.CatalogTransactions;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.modules.market.service.MarketDefinitions;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class LocalCatalogScanTest {
    @TempDir Path root;
    private final ObjectMapper json = new ObjectMapper();
    private static final String SCOPE = "xx/stock/base/1d";
    private static final String NAME = SCOPE + "/2025/01/20250102.parquet.json";

    private void install() throws Exception {
        Path catalog = root.resolve("catalog");
        Files.createDirectories(catalog.resolve(NAME).getParent());
        json.writeValue(catalog.resolve(NAME).toFile(), Map.of("start_date", "2025-01-02", "end_date", "2025-01-02",
                "rows", 1, "instruments", 1, "data_days", 1, "size_bytes", 123, "daily_rows", Map.of("2025-01-02", 1)));
        json.writeValue(catalog.resolve(SCOPE + "/index.json").toFile(), Map.of("schema_version", 6,
                "instrument_column", "instrument", "time_column", "day", "fields", List.of("instrument", "day"), "name", "Prices"));
    }

    @Test void scopedReaderCanFinishWhileFullReaderIsBlockedAndTheyShareEachRead() throws Exception {
        install();
        var jobs = new AsyncOperations();
        var files = spy(new LocalCatalogFiles(json, new CatalogSyncPolicy(), jobs));
        var evidence = mock(PackageEvidenceInspector.class);
        when(evidence.inspectPackage(any(), any(), any(), anyBoolean(), anyBoolean(), anyBoolean(), anyBoolean(), anyBoolean()))
                .thenAnswer(call -> call.getArgument(2));
        var scan = spy(new LocalCatalogScan(files, evidence, new MarketDefinitions(json), jobs, new CatalogTransactions(json), null));
        var started = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        Path catalog = root.resolve("catalog");
        doAnswer(call -> {
            started.countDown();
            assertTrue(resume.await(5, TimeUnit.SECONDS));
            return call.callRealMethod();
        }).when(scan).list(catalog, catalog);
        var background = Executors.newSingleThreadExecutor();
        try {
            var complete = background.submit(() -> scan.scan(Map.of("root", root.toString(), "readonly", true)));
            assertTrue(started.await(5, TimeUnit.SECONDS));
            var scope = scan.scan(Map.of("root", root.toString(), "readonly", true, "scope", SCOPE));
            resume.countDown();
            assertEquals(scope, complete.get(5, TimeUnit.SECONDS));
            verify(files).packageFile(root, NAME);
            verify(files).rawIndex(root, SCOPE + "/index.json");
            verify(scan).list(catalog, catalog.resolve(SCOPE));
            scan.scan(Map.of("root", root.toString(), "readonly", true, "scope", SCOPE));
            verify(files, times(2)).packageFile(root, NAME);
        } finally {
            resume.countDown();
            background.shutdownNow();
            scan.close();
        }
    }

    @Test void catalogChangeDuringFileInspectionDiscardsTheResult() throws Exception {
        install();
        var jobs = new AsyncOperations();
        var files = new LocalCatalogFiles(json, new CatalogSyncPolicy(), jobs);
        var evidence = mock(PackageEvidenceInspector.class);
        when(evidence.inspectPackage(any(), any(), any(), anyBoolean(), anyBoolean(), anyBoolean(), anyBoolean(), anyBoolean()))
                .thenAnswer(call -> {
                    Files.createDirectories(root.resolve(".state/catalog"));
                    Files.writeString(root.resolve(".state/catalog/transaction.json"), "{}");
                    return call.getArgument(2);
                });
        var scan = new LocalCatalogScan(files, evidence, new MarketDefinitions(json), jobs, new CatalogTransactions(json), null);
        try {
            assertTrue(assertThrows(IllegalArgumentException.class, () -> scan.scan(
                    Map.of("root", root.toString(), "readonly", true))).getMessage().contains("正在更新"));
        } finally {
            scan.close();
        }
    }
}
