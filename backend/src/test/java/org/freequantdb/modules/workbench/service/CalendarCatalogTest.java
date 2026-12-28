package org.freequantdb.modules.workbench.service;

import org.freequantdb.modules.catalog.service.CatalogPresentation;

import org.freequantdb.modules.catalog.service.CoverageService;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class CalendarCatalogTest {
    @TempDir Path root;
    private static final LocalDate TODAY = LocalDate.of(2026, 2, 4);
    private static final String HASH = "a".repeat(40);
    private static final Map<String, Object> WINDOW = Map.of(
            "scope", "zz/market/sample/1d", "year", "2026", "month", "02");

    @Test
    void publishedDatesRenderWhileEvidenceIsHeldAndDeletingAJsonDropsTheDate() throws Exception {
        var index = write("index.json", """
                {"schema_version":6,"name":"Synthetic","fields":["instrument","trading_date"],
                 "instrument_column":"instrument","time_column":"trading_date",
                 "provided_range":{"start_date":"2026-02-01","end_date":"2026-02-03"},
                 "period_states":{"20260202":0}}
                """);
        var packageFile = write("2026/02/20260201.parquet.json", """
                {"start_date":"2026-02-01","end_date":"2026-02-01","rows":8,"data_days":1,
                 "instruments":1,"size_bytes":500,"daily_rows":{"2026-02-01":8},"magnet":"magnet:?xt=urn:btih:%s"}
                """.formatted(HASH));
        var evidence = mock(CalendarEvidence.class);
        var calls = new AtomicInteger();
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(evidence.receiving(any())).thenReturn(Set.of());
        when(evidence.observe(any(), anyMap(), anyList())).thenAnswer(call -> {
            calls.incrementAndGet();
            started.countDown();
            assertTrue(release.await(10, TimeUnit.SECONDS));
            java.util.List<Map<String, Object>> rows = call.getArgument(2);
            return rows.stream().map(row -> {
                Map<String, Object> ready = new LinkedHashMap<>(row);
                ready.put("local_status", "available");
                ready.put("status", "local");
                return ready;
            }).toList();
        });
        var calendar = new CalendarCatalog(new ObjectMapper(), new CoverageService(), evidence);
        try {
            var header = assertTimeoutPreemptively(Duration.ofSeconds(2), () -> calendar.read(root, WINDOW, TODAY));
            assertEquals(Map.of("start_date", "2026-02-01", "end_date", "2026-02-03"), header.get("provided_range"));
            assertEquals("pending", header.get("verification"));
            assertNull(day(header, 0).get("data_status"));
            assertEquals("empty", day(header, 1).get("data_status"));

            var catalog = waitFor(calendar, result -> Boolean.TRUE.equals(result.get("catalog_ready")));
            assertTrue(started.await(2, TimeUnit.SECONDS));
            assertEquals("pending", catalog.get("verification"));
            assertEquals(8L, day(catalog, 0).get("rows"));
            assertEquals("missing", day(catalog, 0).get("download_status"));
            assertEquals("no_data", day(catalog, 2).get("data_status"));
            assertEquals(28, CatalogPresentation.objects(catalog, "days").size());
            assertEquals("20260228", day(catalog, 27).get("period"));
            assertEquals("no_data", day(catalog, 27).get("data_status"));
            assertNull(day(catalog, 27).get("download_status"));
            assertEquals(1, calls.get());

            release.countDown();
            var checked = waitFor(calendar, result -> "ready".equals(result.get("verification")));
            assertEquals("ready", day(checked, 0).get("download_status"));
            assertEquals(checked, calendar.read(root, WINDOW, TODAY));
            assertEquals(1, calls.get());

            Files.delete(packageFile);
            calendar.invalidate(); // The same invalidation used by directory synchronization.
            var empty = waitFor(calendar, result -> Boolean.TRUE.equals(result.get("catalog_ready")));
            assertEquals("no_data", day(empty, 0).get("data_status"));
            Files.delete(index);
            assertThrows(NoSuchFileException.class, () -> calendar.read(root, WINDOW, TODAY));
        } finally {
            release.countDown();
            calendar.close();
        }
    }

    @Test
    void warmsUnopenedDatasetsAndUsesCachedPublishedFactsOnRestart() throws Exception {
        var today = LocalDate.now();
        String date = today.toString();
        String period = date.replace("-", "");
        write("index.json", """
                {"schema_version":6,"name":"Synthetic","fields":["instrument","trading_date"],
                 "instrument_column":"instrument","time_column":"trading_date",
                 "provided_range":{"start_date":"%s","end_date":"%s"}}
                """.formatted(date, date));
        write(period.substring(0, 4) + "/" + period.substring(4, 6) + "/" + period + ".parquet.json", """
                {"start_date":"%s","end_date":"%s","rows":8,"data_days":1,
                 "instruments":1,"size_bytes":500,"daily_rows":{"%s":8},"magnet":"magnet:?xt=urn:btih:%s"}
                """.formatted(date, date, date, HASH));
        Files.writeString(root.resolve("catalog/index.json"),
                "{\"schema_version\":6,\"datasets\":[\"zz/market/sample/1d/index.json\"],\"packages\":[]}");
        var window = Map.<String, Object>of("scope", "zz/market/sample/1d",
                "year", period.substring(0, 4), "month", period.substring(4, 6));
        var json = new ObjectMapper();

        for (int start = 0; start < 2; start++) {
            var evidence = mock(CalendarEvidence.class);
            var observed = new CountDownLatch(1);
            when(evidence.observe(any(), anyMap(), anyList())).thenAnswer(call -> {
                observed.countDown();
                return call.getArgument(2);
            });
            var service = new CalendarCatalog(json, new CoverageService(), evidence);
            try {
                service.warm(root);
                assertTrue(observed.await(5, TimeUnit.SECONDS), "dataset warmed without a calendar request");
                var first = service.read(root, window, today);
                assertEquals(true, first.get("catalog_ready"));
                assertEquals(8L, day(first, today.getDayOfMonth() - 1).get("rows"));
                var cacheDir = root.resolve(".state/cache/calendars");
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (System.nanoTime() < deadline && !hasCacheFile(cacheDir)) Thread.sleep(10);
                assertTrue(hasCacheFile(cacheDir), "published calendar persisted below the data root");
                verify(evidence, times(1)).observe(any(), anyMap(), anyList());
            } finally {
                service.close();
            }
        }
    }

    @Test
    void rejectsMissingScopeAndAcceptsExplicitScope() throws Exception {
        write("index.json", """
                {"schema_version":6,"name":"Synthetic","fields":["instrument","trading_date"],
                 "instrument_column":"instrument","time_column":"trading_date"}
                """);
        var evidence = mock(CalendarEvidence.class);
        when(evidence.receiving(any())).thenReturn(Set.of());
        when(evidence.observe(any(), anyMap(), anyList())).thenAnswer(call -> call.getArgument(2));
        var calendar = new CalendarCatalog(new ObjectMapper(), new CoverageService(), evidence);
        try {
            assertThrows(IllegalArgumentException.class,
                    () -> calendar.read(root, Map.of("year", "2026", "month", "02"), TODAY));
            var result = calendar.read(root, Map.of("scope", "zz/market/sample/1d", "year", "2026", "month", "02"), TODAY);
            assertEquals("zz/market/sample/1d", result.get("scope"));
            waitFor(calendar, r -> Boolean.TRUE.equals(r.get("catalog_ready")));
        } finally {
            calendar.close();
        }
    }

    private static boolean hasCacheFile(Path directory) throws IOException {
        if (!Files.isDirectory(directory)) return false;
        try (var files = Files.list(directory)) {
            return files.anyMatch(path -> path.toString().endsWith(".json"));
        }
    }

    private Path write(String name, String json) throws IOException {
        var path = root.resolve("catalog/zz/market/sample/1d").resolve(name);
        Files.createDirectories(path.getParent());
        return Files.writeString(path, json);
    }

    private Map<String, Object> waitFor(CalendarCatalog calendar, Predicate<Map<String, Object>> condition)
            throws Exception {
        long timeout = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        do {
            var result = calendar.read(root, WINDOW, TODAY);
            if (condition.test(result)) return result;
            Thread.sleep(10);
        } while (System.nanoTime() < timeout);
        throw new AssertionError("Calendar did not reach the expected phase");
    }

    private static Map<String, Object> day(Map<String, Object> view, int index) {
        return CatalogPresentation.objects(view, "days").get(index);
    }
}
