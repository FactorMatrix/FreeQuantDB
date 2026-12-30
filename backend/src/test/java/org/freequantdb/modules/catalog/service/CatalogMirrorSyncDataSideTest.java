package org.freequantdb.modules.catalog.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.modules.catalog.api.CatalogScanHook;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

class CatalogMirrorSyncDataSideTest {
    private static String sha256(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    @Test
    @SuppressWarnings("unchecked")
    void prepareAndApplyBatchHashWriteDeleteAndEmitProgress(@TempDir Path root) throws Exception {
        var json = new ObjectMapper();
        var tx = new CatalogTransactions(json);
        var files = new LocalCatalogFiles(json, new CatalogSyncPolicy(), mock(AsyncOperations.class));
        var sync = new CatalogMirrorSync(
                mock(MirrorCatalog.class), files, new CatalogSyncPolicy(), tx,
                null, mock(AsyncOperations.class), mock(CatalogScanHook.class), new ExecutionRouter(json));

        byte[] existing = "{\"schema_version\":6,\"name\":\"a\"}".getBytes(StandardCharsets.UTF_8);
        byte[] oldPkg = """
                {"start_date":"2026-01-01","end_date":"2026-01-01","rows":1,"data_days":1,"size_bytes":10,"daily_rows":{"2026-01-01":1}}
                """.strip().getBytes(StandardCharsets.UTF_8);
        Path idx = root.resolve("catalog/cn/test/index.json");
        Path pkg = root.resolve("catalog/cn/test/2026/01/20260101.parquet.json");
        Files.createDirectories(pkg.getParent());
        Files.write(idx, existing);
        Files.write(pkg, oldPkg);
        Files.createDirectories(root.resolve(".state/catalog"));
        Files.writeString(root.resolve(".state/catalog/sync.json"), json.writeValueAsString(Map.of(
                "files", Map.of(
                        "cn/test/index.json", Map.of("source", "src"),
                        "cn/test/2026/01/20260101.parquet.json", Map.of("source", "src")))));

        var prepareEvents = new ArrayList<Map<String, Object>>();
        var prepared = sync.executeDataSidePrepare(
                root,
                Map.of("paths", List.of("cn/test/index.json", "cn/test/new.json")),
                2,
                prepareEvents::add);
        var hashes = (Map<String, String>) prepared.get("hashes");
        assertEquals(sha256(existing), hashes.get("cn/test/index.json"));
        assertNull(hashes.get("cn/test/new.json"));
        assertTrue(prepareEvents.stream().anyMatch(e -> "hashing".equals(e.get("phase"))));
        var ranges = (Map<String, Map<String, String>>) prepared.get("candidate_ranges");
        assertEquals(Map.of("start_date", "2026-01-01", "end_date", "2026-01-01"),
                ranges.get("cn/test/2026/01/20260101.parquet.json"));

        byte[] added = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
        var applyEvents = new ArrayList<Map<String, Object>>();
        var applied = tx.executeDataSideApply(
                root,
                Map.of(
                        "writes", Map.of("cn/test/new.json", Base64.getEncoder().encodeToString(added)),
                        "deletes", List.of("cn/test/2026/01/20260101.parquet.json"),
                        "records", Map.of(
                                "cn/test/index.json", Map.of("source", "src"),
                                "cn/test/new.json", Map.of("source", "src")),
                        "skipped", 1),
                2,
                applyEvents::add);
        assertEquals(1, applied.get("written"));
        assertEquals(1, applied.get("deleted"));
        assertEquals(1, applied.get("skipped"));
        assertArrayEquals(added, Files.readAllBytes(root.resolve("catalog/cn/test/new.json")));
        assertFalse(Files.exists(pkg));
        assertFalse(Files.exists(root.resolve(".state/catalog/transaction.json")));
        assertTrue(applyEvents.stream().anyMatch(e ->
                "applying".equals(e.get("phase"))
                        && Integer.valueOf(1).equals(e.get("skipped"))
                        && Integer.valueOf(2).equals(e.get("total"))));
    }
}
