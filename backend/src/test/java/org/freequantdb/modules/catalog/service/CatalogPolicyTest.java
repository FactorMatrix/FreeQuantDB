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
        var policy = new CatalogSyncPolicy();
        var evidence =
                List.of(
                        Map.of("path", "a.json", "id", "hash"),
                        Map.of("path", "b.json", "id", "hash"));
        var error =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> policy.catalogIdentities(Map.of("packages", evidence)));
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
        var rows =
                List.of(
                        Map.of("period", "200501", "daily_rows", Map.of(first, 3, second, 5)),
                        Map.of("period", "20050105", "daily_rows", Map.of(second, 0)));
        var choice =
                new CatalogEnrollment()
                        .scopeCandidates(Map.of(
                                        "first",
                                        first,
                                        "last",
                                        last,
                                        "packages",
                                        rows,
                                        "states",
                                        Map.of(first, "empty", last, "empty")));
        assertEquals(
                Map.of("positions", List.of(0), "states", Map.of(second, "empty", last, "empty")),
                choice);
    }

    @Test
    void knownEmptyPeriodAndMissingDeclarationAreDistinct() {
        var policy = new CatalogEnrollment();
        var options =
                new HashMap<String, Object>(
                        Map.of("first", "2025-01-01", "last", "2025-01-03", "state_count", 2));
        assertEquals("no_data", policy.emptyStatus(options));
        options.put("state_count", 3);
        assertEquals("empty", policy.emptyStatus(options));
    }

    @Test
    void monthlyCorrectionRequiresItsExactIdentityEvenWhenAllDaysAreLocallyVerified() {
        var candidate =
                Map.of(
                        "info_hash",
                        "new",
                        "file",
                        "market.parquet",
                        "path",
                        "a.json",
                        "daily_rows",
                        Map.of("2005-01-04", 10));
        var policy = new CatalogEnrollment();
        var proof =
                (Map<?, ?>)
                        policy.enrollProof(Map.of(
                                        "ready",
                                        List.of(),
                                        "packages",
                                        List.of(candidate),
                                        "market",
                                        true,
                                        "previous",
                                        Map.of("a.json", "old")));
        assertEquals(List.of(0), proof.get("scheduled"));
        assertEquals(Map.of(), proof.get("days"));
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
