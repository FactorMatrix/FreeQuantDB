package org.freequantdb.core.catalog;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.freequantdb.core.coverage.CoverageService;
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
            "dataset", "zz/market/sample", "frequency", "1d", "year", "2026", "month", "02");

    @Test
    void publishedDatesRenderWhileEvidenceIsHeldAndDeletingAJsonDropsTheDate() throws Exception {
        var index = write("index.json", """
                {"schema_version":5,"name":"Synthetic","fields":["instrument","trading_date"],
                 "instrument_column":"instrument","time_column":"trading_date",
                 "provided_range":{"start_date":"2026-02-01","end_date":"2026-02-03"},
                 "period_states":{"2026-02-02":"empty"}}
                """);
        var packageFile = write("2026/02/20260201.parquet.json", """
                {"start_date":"2026-02-01","end_date":"2026-02-01","rows":8,"trading_days":1,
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
