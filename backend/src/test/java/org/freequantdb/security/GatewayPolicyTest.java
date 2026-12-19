package org.freequantdb.security;

import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

class GatewayPolicyTest {
    private final GatewayPolicy policy = new GatewayPolicy();

    private int status(String path, boolean authenticated) {
        var result = (Map<?,?>) policy.handle("gateway.access", Map.of(
                "path", path, "host", "127.0.0.1", "peer", "127.0.0.1",
                "container", true, "authenticated", authenticated));
        return (int) result.get("status");
    }

    @Test
    void mvcAndAccessPolicyMustUseTheSameCanonicalRouteName() {
        assertEquals(200, status("/healthz", false));
        assertEquals(401, status("/api/action/provider_start", false));
        assertEquals(200, status("/api/action/provider_start", true));
        assertEquals(404, status("/api/action/catalog_import", true));
        assertEquals(400, status("/api/action/sample%20route", true));
        assertEquals(400, status("/api//action/sample", true));
    }
}
