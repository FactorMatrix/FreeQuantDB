package org.freequantdb.modules.query.service;

import org.freequantdb.modules.market.service.MarketCoverage;
import org.freequantdb.modules.validation.service.InspectionPolicy;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import java.util.*;

class QueryContractTest {
    @Test void protectTextCellsAndColumnNamesInSpreadsheetExports() {
        for (String text : List.of("=1+1"," +1","-1+5","@SUM","\t=1"))
            assertEquals("'" + text, WorkbenchQueries.csvText(text));
        assertEquals("ABC-01", WorkbenchQueries.csvText("ABC-01"));
    }

    @Test
    void auditsPreserveDeclaredDayOrderAndResolveLongRevisionNumbers() {
        var days = List.of("2025-01-03", "2025-01-02");
        var entry = new MarketCoverage.Entry("202501", "a", days, false, true);
        var audit =
                (Map<?, ?>)
                        MarketCoverage.coverage(
                                new MarketCoverage.Audit(
                                        null,
                                        null,
                                        List.of(entry),
                                        List.of(entry),
                                        new TreeSet<>(days)));
        assertEquals(days, new ArrayList<>(((Map<?, ?>) audit.get("sources")).keySet()));
        var low =
                new LocalSources.Source(
                        "a",
                        "202501",
                        false,
                        4L,
                        days.get(1),
                        days.get(0),
                        true,
                        days,
                        days,
                        Map.of());
        var high =
                new LocalSources.Source(
                        "b",
                        "202501",
                        false,
                        (long) Integer.MAX_VALUE + 1,
                        days.get(1),
                        days.get(0),
                        true,
                        days,
                        days,
                        Map.of());
        var sources =
                (Map<?, ?>)
                        LocalSources.choose(
                                new LocalSources.Query(
                                        days, Map.of(), Map.of(), List.of(low, high)));
        assertEquals(Map.of(days.get(0), "b", days.get(1), "b"), sources.get("chosen"));
    }

    @Test
    void projectsKeysOnceAndPreservesRequestedOrder() {
        var service = new QuerySelection();
        var args =
                new HashMap<String, Object>(
                        Map.of(
                                "asset",
                                "stock",
                                "frequency",
                                "1m",
                                "adjust",
                                "none",
                                "keys",
                                List.of("instrument", "datetime"),
                                "allowed",
                                List.of("instrument", "datetime", "close", "volume"),
                                "fields",
                                List.of("volume", "instrument", "close"),
                                "instruments",
                                List.of("000001.SZ", "000001.SZ"),
                                "patterns",
                                Map.of("SZ", "[0-9]{6}")));
        assertEquals(
                Map.of(
                        "fields",
                        List.of("instrument", "datetime", "volume", "close"),
                        "instruments",
                        List.of("000001.SZ")),
                service.querySelect(args));
        var exact = new HashMap<>(args);
        exact.put("fields", List.of("close", "instrument"));
        exact.put("exact_projection", true);
        assertEquals(
                Map.of("fields", List.of("close", "instrument"), "instruments", List.of("000001.SZ")),
                service.querySelect(exact));
        var timeless = new HashMap<String, Object>(Map.of(
                "descriptor", true,
                "adjust", "none",
                "keys", List.of(),
                "allowed", List.of("code", "label"),
                "fields", "label"));
        assertEquals(Map.of("fields", List.of("label"), "instruments", List.of()), service.querySelect(timeless));
        args.put("startTime", "2025-01-01T12:00:00+08:00");
        args.put("endTime", "2025-01-01T03:00:00Z");
        assertThrows(IllegalArgumentException.class, () -> service.querySelect(args));
    }

    @Test
    void sparseCatalogPinAndRichDayDigestHaveIndependentAuthority() {
        String d = "2025-01-02";
        var rich =
                new LocalSources.Source(
                        "a",
                        "202501",
                        false,
                        1,
                        d,
                        d,
                        false,
                        List.of(d),
                        List.of(d),
                        Map.of(d, "old"));
        var day =
                new LocalSources.Source(
                        "b",
                        "20250102",
                        false,
                        1,
                        d,
                        d,
                        false,
                        List.of(d),
                        List.of(d),
                        Map.of(d, "new"));
        var sparse =
                new LocalSources.Source(
                        "c", "2025", true, 1, d, d, true, List.of(d), List.of(), Map.of());
        List<LocalSources.Source> all = List.of(rich, day, sparse);
        assertEquals(
                Map.of("conflict", d),
                LocalSources.choose(new LocalSources.Query(List.of(d), Map.of(), Map.of(), all)));
        assertEquals(
                Map.of("chosen", Map.of(d, "b"), "missing", List.of(), "stale", List.of()),
                LocalSources.choose(
                        new LocalSources.Query(List.of(d), Map.of(), Map.of(d, "new"), all)));
        assertEquals(
                Map.of("chosen", Map.of(d, "c"), "missing", List.of(), "stale", List.of()),
                LocalSources.choose(
                        new LocalSources.Query(List.of(d), Map.of(d, "c"), Map.of(d, "new"), all)));
    }

    @Test
    void invalidFormatIsBlockedAndMissingPackageIsRepairable() {
        var policy = new InspectionPolicy(new ObjectMapper());
        var answer =
                (Map<?, ?>)
                        policy.qualityReport(Map.of(
                                        "files",
                                        List.of(
                                                Map.of(
                                                        "file",
                                                        "damaged",
                                                        "format",
                                                        "invalid",
                                                        "quality",
                                                        "invalid",
                                                        "bt",
                                                        "verified",
                                                        "size",
                                                        10,
                                                        "reasons",
                                                        List.of()),
                                                Map.of(
                                                        "file", "missing", "format", "pending",
                                                        "quality", "pending", "bt", "pending",
                                                        "size", 20, "reasons", List.of())),
                                        "records",
                                        List.of("metadata_conflict", "verified"),
                                        "dates",
                                        List.of("source_unpublished"),
                                        "coverage",
                                        "known"));
        assertEquals(List.of(1), answer.get("items"));
        assertEquals(List.of(0), answer.get("blocked"));
        assertEquals(List.of(0), answer.get("gaps"));
        assertEquals(List.of(0), answer.get("unpublished"));
        assertEquals(20L, answer.get("bytes"));
    }
}
