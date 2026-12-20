package org.freequantdb.modules.catalog.service;

import org.freequantdb.modules.publication.service.PublicationExport;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import java.util.*;

class CatalogPolicyTest {
    @Test
    void sourceSelectionRequiresVerifiedMonthlyBytesBeforeReadingItsReceipt() {
        var month =
                Map.of(
                        "id",
                        "month",
                        "period",
                        "200501",
                        "days",
                        List.of("2005-01-04"),
                        "daily_sources",
                        Map.of("2005-01-04", "a"));
        var daily =
                Map.of(
                        "id",
                        "day",
                        "period",
                        "20050104",
                        "date",
                        "2005-01-04",
                        "daily_sources",
                        Map.of("2005-01-04", "a"));
        var args = new HashMap<String, Object>();
        args.put("entries", List.of(month, daily));
        args.put("timezone", "Asia/Shanghai");
        args.put(
                "index",
                Map.of(
                        "provided_range",
                        Map.of("start_date", "2005-01-04", "end_date", "2005-01-04")));
        var policy = new PublicationPolicy();
        assertEquals(
                Map.of("verify", List.of("month"), "receipts", List.of(), "sources", List.of()),
                policy.publicationSources(args));
        args.put("verified", Map.of("month", true));
        assertEquals(
                Map.of("verify", List.of(), "receipts", List.of("month"), "sources", List.of()),
                policy.publicationSources(args));
        args.put("sealed", Map.of("month", true));
        assertEquals(
                Map.of("verify", List.of(), "receipts", List.of(), "sources", List.of("month")),
                policy.publicationSources(args));
        args.put("sealed", Map.of("month", false));
        assertEquals(
                Map.of("verify", List.of("day"), "receipts", List.of(), "sources", List.of()),
                policy.publicationSources(args));
    }

    @Test
    void failedOrDelayedTransferDoesNotHideAnOlderLocalRevisionInCoverage() {
        var packages =
                List.of(
                        Map.of(
                                "local_status",
                                "new_version",
                                "magnet_status",
                                "available",
                                "task",
                                Map.of("status", "waiting_peers")));
        var raw = new CatalogPresentation().catalogRows(Map.of("packages", packages));
        var decision = (Map<?, ?>) ((List<?>) raw).get(0);
        assertEquals("no_peers", decision.get("status"));
        assertEquals("revision", decision.get("coverage_download_status"));
    }

    @Test
    void duplicateInputDigestIsRejectedEvenIfItsTargetIsPublishedElsewhere() {
        var seen = new java.util.HashSet<String>();
        CatalogSyncPolicy.registerIdentity(seen, "hash", "a.json");
        var error = assertThrows(IllegalArgumentException.class,
                () -> CatalogSyncPolicy.registerIdentity(seen, "hash", "b.json"));
        assertTrue(error.getMessage().contains("b.json"));
    }

    @Test
    void standaloneMonthFilterAppliesAcrossYearsOnlyDuringExport() {
        var policy = new PublicationPolicy();
        assertDoesNotThrow(() -> policy.publicationBounds(Map.of("month", 3)));
        var select = new PublicationExport();
        var rows =
                List.of(
                        Map.of("period", "2005", "months", List.of(2, 3), "sparse", false),
                        Map.of("period", "2006", "months", List.of(2), "sparse", false));
        assertEquals(
                List.of(0),
                select.exportCandidates(Map.of("month", "3", "entries", rows)));
    }

    @Test
    void enrollmentUsesMostSpecificDayAndRetainsExplicitNoIncrement() {
        String first = "2005-01-04", second = "2005-01-05", last = "2005-01-06";
        List<Map<String,Object>> rows = List.of(
                Map.of("period", "200501", "daily_rows", Map.of(first, 3, second, 5)),
                Map.of("period", "20050105", "daily_rows", Map.of(second, 0)));
        var choice = new CatalogEnrollment().scopeCandidates(new ScopeBounds.Bounds(first,last),
                Map.of("period_states",Map.of(first,"empty",last,"empty")),rows);
        assertEquals(List.of(0), choice.positions());
        assertEquals(Map.of(second,"empty",last,"empty"), choice.states());
    }

    @Test
    void knownEmptyPeriodAndMissingDeclarationAreDistinct() {
        var policy = new CatalogEnrollment();
        assertEquals("no_data",policy.emptyStatus("2025-01-01","2025-01-03",2));
        assertEquals("empty",policy.emptyStatus("2025-01-01","2025-01-03",3));
    }

    @Test
    void monthlyCorrectionRequiresItsExactIdentityEvenWhenAllDaysAreLocallyVerified() {
        Map<String,Object> candidate = Map.of("info_hash","new","file","market.parquet",
                "path","a.json","daily_rows",Map.of("2005-01-04",10));
        var proof = new CatalogEnrollment().proof(new ScopeBounds.Bounds(null,null),List.of(candidate),
                Set.of(), Map.of(),Map.of("a.json","old"),true);
        assertEquals(List.of(0),proof.scheduled());
        assertTrue(proof.days().isEmpty());
    }

    @Test
    void retainingAHistoricalIdentityRequiresTheSameTradingDayIndex() {
        var policy = new PublicationPolicy();
        assertEquals(
                "register",
                policy.publicationActivate(Map.of("known", true, "sparse", true)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy.publicationActivate(Map.of("known", true, "days_match", false)));
        assertEquals(
                "retain",
                policy.publicationActivate(Map.of("known", true, "days_match", true, "active", false)));
    }
}
