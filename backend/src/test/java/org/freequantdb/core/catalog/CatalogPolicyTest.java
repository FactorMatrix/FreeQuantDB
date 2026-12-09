package org.freequantdb.core.catalog;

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
                policy.handle("publication.sources", args));
        args.put("verified", Map.of("month", true));
        assertEquals(
                Map.of("verify", List.of(), "receipts", List.of("month"), "sources", List.of()),
                policy.handle("publication.sources", args));
        args.put("sealed", Map.of("month", true));
        assertEquals(
                Map.of("verify", List.of(), "receipts", List.of(), "sources", List.of("month")),
                policy.handle("publication.sources", args));
        args.put("sealed", Map.of("month", false));
        assertEquals(
                Map.of("verify", List.of("day"), "receipts", List.of(), "sources", List.of()),
                policy.handle("publication.sources", args));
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
        var raw = new CatalogPresentation().handle("catalog.rows", Map.of("packages", packages));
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
                        () -> policy.handle("catalog.identities", Map.of("packages", evidence)));
        assertTrue(error.getMessage().contains("b.json"));
    }

    @Test
    void standaloneMonthFilterAppliesAcrossYearsOnlyDuringExport() {
        var policy = new PublicationPolicy();
        assertDoesNotThrow(() -> policy.handle("publication.bounds", Map.of("month", 3)));
        var select = new PublicationExport();
        var rows =
                List.of(
                        Map.of("period", "2005", "months", List.of(2, 3), "sparse", false),
                        Map.of("period", "2006", "months", List.of(2), "sparse", false));
        assertEquals(
                List.of(0),
                select.handle(
                        "publication.export_candidates", Map.of("month", "3", "entries", rows)));
    }
}
