package org.freequantdb.modules.catalog.model;

import static org.junit.jupiter.api.Assertions.*;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class ArchiveRowIndexTest {
    @Test
    void dailyRowsOrderSortsByIsoDateRegardlessOfJsonKeyOrder() {
        var shuffled = new LinkedHashMap<String, Object>();
        shuffled.put("2026-12-22", 120);
        shuffled.put("2026-12-18", 100);
        shuffled.put("2026-12-19", 0);
        shuffled.put("2026-12-21", 150);

        var descriptor = Map.of(
                "row_date_order", "daily_rows",
                "daily_rows", shuffled);
        var spans = ArchiveRowIndex.resolveRowSpans(descriptor, 370);
        assertNotNull(spans);
        assertEquals(List.of(new ArchiveRowIndex.RowSpan(0, 100)), spans.get("2026-12-18"));
        assertNull(spans.get("2026-12-19"));
        assertEquals(List.of(new ArchiveRowIndex.RowSpan(100, 150)), spans.get("2026-12-21"));
        assertEquals(List.of(new ArchiveRowIndex.RowSpan(250, 120)), spans.get("2026-12-22"));
    }

    @Test
    void rowDateRunsTakesPriorityOverDailyRowsOrder() {
        var descriptor = Map.of(
                "row_date_order", "daily_rows",
                "daily_rows", Map.of("2026-12-18", 3, "2026-12-21", 2),
                "row_date_runs", List.of(
                        List.of("2026-12-21", 2),
                        List.of("2026-12-18", 3)));
        var spans = ArchiveRowIndex.resolveRowSpans(descriptor, 5);
        assertEquals(List.of(new ArchiveRowIndex.RowSpan(0, 2)), spans.get("2026-12-21"));
        assertEquals(List.of(new ArchiveRowIndex.RowSpan(2, 3)), spans.get("2026-12-18"));
    }

    @Test
    void mapsAlignedAndUnalignedRowGroupsCorrectly() {
        var descriptor = Map.of(
                "row_date_order", "daily_rows",
                "daily_rows", Map.of("2026-12-18", 100, "2026-12-21", 150, "2026-12-22", 120));
        var spans = ArchiveRowIndex.resolveRowSpans(descriptor, 370);

        // Aligned: each day matches whole row group(s).
        var aligned = ArchiveRowIndex.alignedRowGroups(spans, List.of(100L, 100L, 50L, 120L));
        assertNotNull(aligned);
        assertEquals(List.of(0), aligned.get("2026-12-18"));
        assertEquals(List.of(1, 2), aligned.get("2026-12-21"));
        assertEquals(List.of(3), aligned.get("2026-12-22"));

        // Unaligned: one row group spans multiple dates.
        assertNull(ArchiveRowIndex.alignedRowGroups(spans, List.of(150L, 220L)));
        var slices = ArchiveRowIndex.slicesForDays(spans, Set.of("2026-12-21"), List.of(150L, 220L));
        assertEquals(List.of(
                new ArchiveRowIndex.GroupSlice(0, 100, 50),
                new ArchiveRowIndex.GroupSlice(1, 0, 100)), slices);
    }

    @Test
    void rejectsSumMismatchAndUnsupportedOrder() {
        assertThrows(IllegalArgumentException.class, () -> ArchiveRowIndex.resolveRowSpans(
                Map.of("row_date_order", "daily_rows", "daily_rows", Map.of("2026-12-21", 10)), 11));
        assertThrows(IllegalArgumentException.class, () -> ArchiveRowIndex.resolveRowSpans(
                Map.of("row_date_order", "invalid", "daily_rows", Map.of("2026-12-21", 10)), 10));
        assertThrows(IllegalArgumentException.class, () -> CatalogManifest.parsePackage(Map.of(
                "path", "cn/future/base/1m/2026/12/20261221.parquet.json",
                "payload", Map.of(
                        "start_date", "2026-12-21",
                        "end_date", "2026-12-21",
                        "rows", 10,
                        "data_days", 1,
                        "size_bytes", 100,
                        "daily_rows", Map.of("2026-12-21", 10),
                        "row_date_order", "unknown"))));
    }

    @Test
    void catalogManifestAcceptsDailyRowsOrderWithoutRowDateRuns() {
        var parsed = CatalogManifest.parsePackage(Map.of(
                "path", "cn/future/base/1m/2026/12/20261221.parquet.json",
                "payload", Map.of(
                        "start_date", "2026-12-21",
                        "end_date", "2026-12-21",
                        "rows", 10,
                        "instruments", 2,
                        "data_days", 1,
                        "size_bytes", 100,
                        "daily_rows", Map.of("2026-12-21", 10),
                        "row_date_order", "daily_rows")));
        assertEquals("20261221", parsed.get("period"));
    }

    @Test
    void frequencyResolutionDoesNotInspectTradingDateColumn() {
        var defs = assertDoesNotThrow(() ->
                new org.freequantdb.modules.market.service.MarketDefinitions(
                        new com.fasterxml.jackson.databind.ObjectMapper()));
        assertEquals("1m", defs.schemaFrequency(Map.of(
                "active", "",
                "frequencies", List.of("1m", "1d"),
                "daily", true, // intentionally contradictory legacy hint must be ignored
                "requested", "1m")));
        assertEquals("1m", defs.schemaFrequency(Map.of(
                "active", "1m",
                "frequencies", List.of("1d", "1m"),
                "requested", "1m")));
    }

    @Test
    void returnsNullWhenNeitherRunsNorOrderDeclared() {
        assertNull(ArchiveRowIndex.resolveRowSpans(Map.of("daily_rows", Map.of("2026-12-21", 10)), 10));
        assertEquals("2026-12-21", ArchiveRowIndex.singlePositiveDay(Map.of("2026-12-20", 0, "2026-12-21", 5)));
        assertNull(ArchiveRowIndex.singlePositiveDay(Map.of("2026-12-20", 1, "2026-12-21", 5)));
    }
}
