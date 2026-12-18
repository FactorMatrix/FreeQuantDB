package org.freequantdb.modules.catalog.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

class SourceManagementTest {
    private final SourceManagement management = new SourceManagement();

    @Test
    void onlyExplicitBooleanPermitsActualUpstreamFetch() {
        Map<String, Object> request = new HashMap<>(Map.of(
                "dataset", "xx/synthetic/quotes", "frequency", "1d", "frequencies", List.of("1d"),
                "start_date", "2026-01-01", "end_date", "2026-01-02",
                "symbols", List.of("SYNTHETIC"), "calendar", List.of("2026-01-02"),
                "version", 1, "real", true, "dry_run", true));
        assertEquals(true, ((Map<?, ?>) management.handle("source.request", request)).get("dry_run"));
        request.put("dry_run", false);
        request.put("authorized", "true");
        assertThrows(IllegalArgumentException.class, () -> management.handle("source.request", request));
        request.put("authorized", true);
        assertEquals(List.of("2026-01-02"), ((Map<?, ?>) management.handle("source.request", request)).get("expected"));
    }

    @Test
    void credentialValuesAndOutsideSymbolsRemainRejected() {
        assertThrows(IllegalArgumentException.class, () -> management.handle("source.configure_fields",
                Map.of("id", "example", "settings_keys", List.of("provider_token"))));
        assertEquals("example", management.handle("source.configure_fields",
                Map.of("id", "example", "settings_keys", List.of("provider_token_env"))));
        Map<String, Object> observation = Map.of("expected", List.of("2026-01-02"), "start_date", "2026-01-01",
                "end_date", "2026-01-02", "actual_dates", List.of("2026-01-02"),
                "symbols", List.of("ALLOWED"), "actual_symbols", List.of("OUTSIDE"));
        assertThrows(IllegalArgumentException.class, () -> management.handle("source.verify", observation));
    }
}
