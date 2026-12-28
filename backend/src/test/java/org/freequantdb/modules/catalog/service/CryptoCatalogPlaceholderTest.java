package org.freequantdb.modules.catalog.service;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.junit.jupiter.api.Test;

class CryptoCatalogPlaceholderTest {
    private final ObjectMapper json = new ObjectMapper();

    private static final Set<String> EXPECTED_CRYPTO_SCOPES = Set.of(
            "crypto/binance/spot/base/1m",
            "crypto/binance/spot/base/1h",
            "crypto/binance/spot/quote/1m",
            "crypto/binance/spot/quote/1h",
            "crypto/binance/spot/info/event",
            "crypto/binance/future/base/1m",
            "crypto/binance/future/base/1h",
            "crypto/binance/future/quote/1m",
            "crypto/binance/future/quote/1h",
            "crypto/binance/future/mark_price/1m",
            "crypto/binance/future/mark_price/1h",
            "crypto/binance/future/funding_rate",
            "crypto/binance/future/info/event");

    @Test
    void repoCatalogContainsExact13ValidCryptoPlaceholdersWithIsolatedLabels() throws Exception {
        Path repoRoot = Path.of("..").toRealPath();
        assertTrue(Files.isRegularFile(repoRoot.resolve("catalog/index.json")));
        var files = new LocalCatalogFiles(json, new CatalogSyncPolicy(), new AsyncOperations());

        var rootDoc = files.read(repoRoot, "catalog/index.json");
        assertDoesNotThrow(() -> CatalogManifest.root(rootDoc));

        @SuppressWarnings("unchecked")
        var datasetPaths = (List<String>) rootDoc.get("datasets");
        @SuppressWarnings("unchecked")
        var packagePaths = (List<String>) rootDoc.get("packages");

        var cryptoScopes = datasetPaths.stream()
                .filter(p -> p.startsWith("crypto/"))
                .map(p -> p.substring(0, p.length() - "/index.json".length()))
                .toList();
        assertEquals(13, cryptoScopes.size());
        assertEquals(EXPECTED_CRYPTO_SCOPES, Set.copyOf(cryptoScopes));
        assertEquals(5, cryptoScopes.stream().filter(s -> s.startsWith("crypto/binance/spot/")).count());
        assertEquals(8, cryptoScopes.stream().filter(s -> s.startsWith("crypto/binance/future/")).count());

        // Zero placeholder packages, zero fake data files, zero fake provided_range/period_states.
        assertTrue(packagePaths.stream().noneMatch(p -> p.startsWith("crypto/")));

        var issues = new ArrayList<Map<String, Object>>();
        var indexes = files.indexes(repoRoot, null, issues);
        assertTrue(issues.isEmpty(), "Unexpected catalog issues: " + issues);

        var byScope = new LinkedHashMap<String, Map<String, Object>>();
        for (var idx : indexes) byScope.put((String) idx.get("scope"), idx);

        for (String scope : EXPECTED_CRYPTO_SCOPES) {
            var idx = byScope.get(scope);
            assertNotNull(idx, "Missing index for " + scope);
            assertEquals(6, idx.get("schema_version"));
            assertNull(idx.get("provided_range"), "Placeholder must not declare provided_range: " + scope);
            assertNull(idx.get("period_states"), "Placeholder must not declare period_states: " + scope);
            assertEquals("UTC", idx.get("archive_timezone"));
            assertFalse(Files.exists(repoRoot.resolve("data/" + scope)), "No fake data dir allowed for " + scope);
            if (scope.endsWith("/info/event")) {
                assertEquals(List.of("instrument", "date", "events"), idx.get("fields"));
                assertEquals("instrument", idx.get("instrument_column"));
                assertEquals("date", idx.get("time_column"));
                assertEquals("event", idx.get("kind"));
                assertNull(idx.get("frequency"));
            } else if (scope.endsWith("/funding_rate")) {
                assertEquals(List.of("instrument", "datetime", "funding_rate"), idx.get("fields"));
                assertNull(idx.get("frequency"));
            } else if (scope.contains("/base/")) {
                assertEquals(11, ((List<?>) idx.get("fields")).size());
                assertEquals(scope.endsWith("/1m") ? "1m" : "1h", idx.get("frequency"));
            } else if (scope.contains("/quote/")) {
                assertEquals(12, ((List<?>) idx.get("fields")).size());
                assertEquals(scope.endsWith("/1m") ? "1m" : "1h", idx.get("frequency"));
            } else if (scope.contains("/mark_price/")) {
                assertEquals(List.of("instrument", "datetime", "open", "high", "low", "close"), idx.get("fields"));
                assertEquals(scope.endsWith("/1m") ? "1m" : "1h", idx.get("frequency"));
            }
        }

        // Verify exact Chinese label isolation (cn future stays "期货", crypto future becomes "合约").
        @SuppressWarnings("unchecked")
        var cnFutureLabels = (Map<String, String>) byScope.get("cn/future/base/1d").get("labels");
        assertEquals("中国", cnFutureLabels.get("cn"));
        assertEquals("期货", cnFutureLabels.get("cn/future"));
        assertEquals("行情", cnFutureLabels.get("cn/future/base"));
        assertEquals("日K", cnFutureLabels.get("cn/future/base/1d"));

        @SuppressWarnings("unchecked")
        var cnStock1mLabels = (Map<String, String>) byScope.get("cn/stock/base/1m").get("labels");
        assertEquals("分钟K", cnStock1mLabels.get("cn/stock/base/1m"));

        @SuppressWarnings("unchecked")
        var cryptoSpot1m = (Map<String, String>) byScope.get("crypto/binance/spot/base/1m").get("labels");
        assertEquals("数字货币", cryptoSpot1m.get("crypto"));
        assertEquals("币安", cryptoSpot1m.get("crypto/binance"));
        assertEquals("现货", cryptoSpot1m.get("crypto/binance/spot"));
        assertEquals("基础行情", cryptoSpot1m.get("crypto/binance/spot/base"));
        assertEquals("1分钟", cryptoSpot1m.get("crypto/binance/spot/base/1m"));

        @SuppressWarnings("unchecked")
        var cryptoFuture1h = (Map<String, String>) byScope.get("crypto/binance/future/mark_price/1h").get("labels");
        assertEquals("合约", cryptoFuture1h.get("crypto/binance/future"));
        assertEquals("标记价格", cryptoFuture1h.get("crypto/binance/future/mark_price"));
        assertEquals("1小时", cryptoFuture1h.get("crypto/binance/future/mark_price/1h"));

        @SuppressWarnings("unchecked")
        var cryptoFunding = (Map<String, String>) byScope.get("crypto/binance/future/funding_rate").get("labels");
        assertEquals("资金费率", cryptoFunding.get("crypto/binance/future/funding_rate"));
    }
}
