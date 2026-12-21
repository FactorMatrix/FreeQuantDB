package org.freequantdb.modules.catalog.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.junit.jupiter.api.Test;

class CatalogV6ProtocolTest {
    @Test
    void compactZerosAreClippedToTheRequestedDays() {
        var states = Map.of("2023", 0, "202402", 0, "20240302", 0);
        assertTrue(CatalogManifest.declaredEmpty(states, "2023-11-12"));
        assertEquals(Set.of("2024-02-28", "2024-02-29", "2024-03-02"),
                CatalogManifest.emptyDays(states, "2024-02-28", "2024-03-02"));
    }

    @Test
    void validatesLeapAndNonLeapCalendarBounds() {
        assertEquals(LocalDate.of(2012, 2, 29), CatalogManifest.bounds("201202").end());
        assertEquals(LocalDate.of(2024, 2, 29), CatalogManifest.bounds("202402").end());
        assertEquals(LocalDate.of(1900, 2, 28), CatalogManifest.bounds("190002").end());
        assertEquals(LocalDate.of(2100, 2, 28), CatalogManifest.bounds("210002").end());
        assertThrows(IllegalArgumentException.class, () -> CatalogManifest.bounds("19000229"));
        assertThrows(IllegalArgumentException.class, () -> CatalogManifest.bounds("21000229"));
        assertEquals(LocalDate.of(2012, 1, 1), CatalogManifest.bounds("2012").start());
        assertEquals(LocalDate.of(2012, 12, 31), CatalogManifest.bounds("2012").end());
    }

    @Test
    void acceptsOptionalDimensionsOpenKindAndCustomScopes() {
        // Macro without instrument_column
        var macro = CatalogManifest.dataset("global/macro/indicator/monthly/index.json", Map.of(
                "schema_version", 6,
                "name", "Macro CPI",
                "fields", List.of("date", "value"),
                "time_column", "date",
                "kind", "indicator",
                "period_states", Map.of("2024", 0)));
        assertEquals("global/macro/indicator/monthly", macro.get("scope"));

        // Static snapshot without time_column
        var snap = CatalogManifest.dataset("global/reference/region/snapshot/index.json", Map.of(
                "schema_version", 6,
                "name", "Regions",
                "fields", List.of("code", "name"),
                "instrument_column", "code",
                "kind", "snapshot"));
        assertEquals("global/reference/region/snapshot", snap.get("scope"));

        // Both dimensions omitted
        var plain = CatalogManifest.dataset("demo/custom/table/any/index.json", Map.of(
                "schema_version", 6,
                "name", "Plain table",
                "fields", List.of("a", "b")));
        assertEquals("demo/custom/table/any", plain.get("scope"));

        // Rejects v5
        assertThrows(IllegalArgumentException.class, () ->
                CatalogManifest.root(Map.of("schema_version", 5, "datasets", List.of(), "packages", List.of())));
    }

    @Test
    void rejectsOldEmptyStringAndOverlappingPeriodStatesOrPackages() {
        assertThrows(IllegalArgumentException.class, () ->
                CatalogManifest.dataset("demo/a/b/1d/index.json", Map.of(
                        "schema_version", 6,
                        "name", "Bad",
                        "fields", List.of("a"),
                        "period_states", Map.of("2025-01-01", "empty"))));

        assertThrows(IllegalArgumentException.class, () ->
                CatalogManifest.dataset("demo/a/b/1d/index.json", Map.of(
                        "schema_version", 6,
                        "name", "Overlap",
                        "fields", List.of("a"),
                        "period_states", Map.of("2025", 0, "202501", 0))));

        assertThrows(IllegalArgumentException.class, () ->
                CatalogManifest.root(Map.of(
                        "schema_version", 6,
                        "datasets", List.of("demo/a/b/1d/index.json"),
                        "packages", List.of(
                                "demo/a/b/1d/2025/2025.parquet.json",
                                "demo/a/b/1d/2025/01/202501.parquet.json"))));
    }

    @Test
    void compressesZeroDatesMaximallyWithoutFillingUnknown() {
        var dates = new java.util.ArrayList<LocalDate>();
        for (LocalDate d = LocalDate.of(2024, 1, 1); !d.isAfter(LocalDate.of(2024, 12, 31)); d = d.plusDays(1)) {
            dates.add(d);
        }
        for (LocalDate d = LocalDate.of(2025, 1, 1); !d.isAfter(LocalDate.of(2025, 1, 31)); d = d.plusDays(1)) {
            dates.add(d);
        }
        dates.add(LocalDate.of(2025, 2, 3));
        var compressed = CatalogManifest.compressZeroDates(dates);
        assertEquals(Map.of("2024", 0, "202501", 0, "20250203", 0), compressed);
        assertTrue(!compressed.containsKey("20250204"));
    }

    @Test
    void validatesRowDateRunsAndRejectsMismatchesOrUnmergedConsecutiveDates() {
        var ok = CatalogManifest.parsePackage(Map.of(
                "path", "global/reference/region/snapshot/2026/12/202612.parquet.json",
                "payload", Map.of(
                        "start_date", "2026-12-01",
                        "end_date", "2026-12-31",
                        "rows", 5,
                        "data_days", 2,
                        "size_bytes", 1024,
                        "daily_rows", Map.of("2026-12-01", 2, "2026-12-02", 0, "2026-12-03", 3),
                        "row_date_runs", List.of(List.of("2026-12-01", 2), List.of("2026-12-03", 3)))));
        assertEquals("202612", ok.get("period"));

        // Non-full natural period rejected
        assertThrows(IllegalArgumentException.class, () ->
                CatalogManifest.parsePackage(Map.of(
                        "path", "global/reference/region/snapshot/2026/12/202612.parquet.json",
                        "payload", Map.of(
                                "start_date", "2026-12-02",
                                "end_date", "2026-12-31",
                                "rows", 5,
                                "data_days", 2,
                                "size_bytes", 1024,
                                "daily_rows", Map.of("2026-12-01", 2, "2026-12-03", 3)))));

        // Unmerged consecutive runs rejected
        assertThrows(IllegalArgumentException.class, () ->
                CatalogManifest.parsePackage(Map.of(
                        "path", "global/reference/region/snapshot/2026/12/202612.parquet.json",
                        "payload", Map.of(
                                "start_date", "2026-12-01",
                                "end_date", "2026-12-31",
                                "rows", 5,
                                "data_days", 1,
                                "size_bytes", 1024,
                                "daily_rows", Map.of("2026-12-01", 5),
                                "row_date_runs", List.of(List.of("2026-12-01", 2), List.of("2026-12-01", 3))))));

        // Wrong sum rejected
        assertThrows(IllegalArgumentException.class, () ->
                CatalogManifest.parsePackage(Map.of(
                        "path", "global/reference/region/snapshot/2026/12/202612.parquet.json",
                        "payload", Map.of(
                                "start_date", "2026-12-01",
                                "end_date", "2026-12-31",
                                "rows", 5,
                                "data_days", 2,
                                "size_bytes", 1024,
                                "daily_rows", Map.of("2026-12-01", 2, "2026-12-03", 3),
                                "row_date_runs", List.of(List.of("2026-12-01", 2), List.of("2026-12-03", 4))))));
        assertTrue(Set.of("202612").contains(ok.get("period")));
    }

    @Test
    void verifiesActualParquetDatesInsideV6NaturalPeriodBounds() {
        var verified = org.freequantdb.modules.catalog.model.CatalogEvidence.verify(Map.of(
                "path", "cn/etf/base/1d/2012/2012.parquet",
                "read", "ok",
                "expected", Map.of(
                        "size_bytes", 1315852,
                        "fields", List.of("instrument", "trading_date"),
                        "rows", 10147,
                        "instruments", 47,
                        "data_days", 243,
                        "start_date", "2012-01-01",
                        "end_date", "2012-12-31"),
                "observed", Map.of(
                        "size_bytes", 1315852,
                        "fields", List.of("instrument", "trading_date"),
                        "rows", 10147,
                        "instruments", 47,
                        "data_days", 243,
                        "start_date", "2012-01-04",
                        "end_date", "2012-12-31")));
        assertEquals("available", verified.get("local_status"));
        assertEquals("verified", verified.get("coverage_status"));
        assertTrue(((List<?>) verified.get("issues")).isEmpty());

        var outside = org.freequantdb.modules.catalog.model.CatalogEvidence.verify(Map.of(
                "path", "cn/etf/base/1d/2012/2012.parquet",
                "read", "ok",
                "expected", Map.of(
                        "size_bytes", 1315852,
                        "fields", List.of("instrument", "trading_date"),
                        "rows", 10147,
                        "data_days", 243,
                        "start_date", "2012-01-01",
                        "end_date", "2012-12-31"),
                "observed", Map.of(
                        "size_bytes", 1315852,
                        "fields", List.of("instrument", "trading_date"),
                        "rows", 10147,
                        "data_days", 243,
                        "start_date", "2011-12-31",
                        "end_date", "2012-12-31")));
        assertEquals("invalid", outside.get("local_status"));
        assertEquals("mismatch", outside.get("coverage_status"));
    }
}
