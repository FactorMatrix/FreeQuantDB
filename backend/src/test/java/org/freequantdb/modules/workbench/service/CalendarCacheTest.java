package org.freequantdb.modules.workbench.service;

import org.freequantdb.modules.catalog.service.CatalogPresentation;

import org.freequantdb.modules.catalog.model.CatalogManifest;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class CalendarCacheTest {
    private static final String SCOPE = "zz/market/sample/1d";

    @TempDir Path root;
    private final CalendarCache cache = new CalendarCache(new ObjectMapper());

    @Test void validatesFingerprintAndKeepsPublishedRowsOnly() throws IOException {
        var row = published(SCOPE);
        cache.write(root, SCOPE, "before", List.of(row));
        assertEquals(List.of(row), cache.read(root, SCOPE, "before"));
        assertNull(cache.read(root, SCOPE, "after"));

        row.put("observed", Map.of("rows", 2));
        cache.write(root, SCOPE, "after", List.of(row));
        assertNull(cache.read(root, SCOPE, "after"));

        try (var directory = Files.list(root.resolve(".state/cache/calendars"))) {
            var snapshot = directory.findFirst().orElseThrow();
            Files.writeString(snapshot, Files.readString(snapshot).replace("\"version\":1", "\"version\":2"));
        }
        assertNull(cache.read(root, SCOPE, "before"));
    }

    @Test void keepsOnlySixteenScopeFiles() throws IOException {
        for (int index = 0; index < 18; index++) cache.write(root, "zz/market/sample-" + index + "/1d", "same", List.of());
        try (var directory = Files.list(root.resolve(".state/cache/calendars"))) {
            assertEquals(16, directory.count());
        }
        assertEquals(List.of(), cache.read(root, "zz/market/sample-17/1d", "same"));
    }

    @Test void skipsLinkedCacheDirectory() throws IOException {
        var outside = Files.createDirectory(root.resolve("outside"));
        try { Files.createSymbolicLink(root.resolve(".state"), outside); }
        catch (IOException | UnsupportedOperationException error) { assumeTrue(false, "symbolic link unavailable"); }
        cache.write(root, SCOPE, "before", List.of(published(SCOPE)));
        assertNull(cache.read(root, SCOPE, "before"));
        try (var directory = Files.list(outside)) {
            assertEquals(0, directory.count());
        }
    }

    private static Map<String, Object> published(String scope) {
        var date = "2026-02-01";
        var path = scope + "/2026/02/20260201.parquet.json";
        var row = new LinkedHashMap<String, Object>(Map.of("start_date", date, "end_date", date, "rows", 8,
                "trading_days", 1, "instruments", 1, "size_bytes", 500, "daily_rows", Map.of(date, 8)));
        row.putAll(CatalogManifest.parsePackage(Map.of("path", path, "payload", row)));
        row.put("local_status", "missing");
        row.put("status", CatalogPresentation.status(row));
        return row;
    }
}
