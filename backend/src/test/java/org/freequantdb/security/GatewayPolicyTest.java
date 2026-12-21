package org.freequantdb.security;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

class GatewayPolicyTest {
    private final GatewayPolicy policy = new GatewayPolicy();

    @Test
    void explicitProxyOriginStillRequiresServiceCredentialsAndSameOrigin() {
        String base = "https://workbench.example:8443";
        var proxy = new GatewayPolicy(base);
        assertEquals(true, proxy.httpsProxy("workbench.example:8443"));
        assertEquals(false, proxy.httpsProxy("workbench.example"));
        for (boolean signed : java.util.List.of(true, false)) {
            assertEquals(signed ? 200 : 401, proxy.authorize(new GatewayPolicy.Request(
                    "/api/action/storage_list", "workbench.example", base, base, "same-origin",
                    "127.0.0.1", true, true, signed)).status());
        }
        assertEquals(403, proxy.authorize(new GatewayPolicy.Request("/api/action/storage_list",
                "workbench.example", base, "https://other.example", null, "::1", true, true, true)).status());
    }

    private int status(String path, boolean authenticated) {
        return policy.authorize(new GatewayPolicy.Request(path, "127.0.0.1", "http://127.0.0.1",
                null, null, "127.0.0.1", false, true, authenticated)).status();
    }

    @Test
    void forwardedContainerAndLanRequestsAllowLocalManagement() {
        for (var name : java.util.List.of("storage_open", "storage_switch", "easytier_host_start", "catalog_import")) {
            var forwarded = policy.authorize(new GatewayPolicy.Request("/api/action/" + name, "localhost",
                    "http://localhost", null, null, "::1", true, false, true));
            assertEquals(200, forwarded.status());
            assertEquals(true, forwarded.capabilities(true).get("easytier_can_manage"));

            var unauthenticated = policy.authorize(new GatewayPolicy.Request("/api/action/" + name, "localhost",
                    "http://localhost", null, null, "::1", true, false, false));
            assertEquals(401, unauthenticated.status());

            var container = policy.authorize(new GatewayPolicy.Request("/api/action/" + name, "localhost",
                    "http://localhost", null, null, "::1", false, true, true));
            assertEquals(200, container.status());
            assertEquals(true, container.capabilities(true).get("easytier_can_manage"));

            var lan = policy.authorize(new GatewayPolicy.Request("/api/action/" + name, "100.126.208.69",
                    "http://100.126.208.69:18787", null, null, "100.109.63.80", false, true, true));
            assertEquals(200, lan.status());
            assertEquals(true, lan.capabilities(true).get("easytier_can_manage"));
        }
    }

    @Test
    void supportsBracketedIpv6WithoutGrantingImplicitAccess() {
        for (boolean authenticated : java.util.List.of(true, false)) {
            var result = policy.authorize(new GatewayPolicy.Request("/api/status", "[::1]",
                    "http://[::1]:8787", null, null, "::1", false, false, authenticated));
            assertEquals(authenticated ? 200 : 401, result.status());
            assertEquals(authenticated, result.management());
        }
    }

    @Test
    void rejectsUntrustedHostAndUnauthenticatedManagement() {
        assertEquals(403, policy.authorize(new GatewayPolicy.Request("/", "example.invalid",
                "http://example.invalid", null, null, "127.0.0.1", false, false, false)).status());
        assertEquals(401, policy.authorize(new GatewayPolicy.Request("/api/action/storage_open", "192.168.1.2",
                "http://192.168.1.2", null, null, "192.168.1.3", false, true, false)).status());
    }

    @Test
    void mvcAndAccessPolicyMustUseTheSameCanonicalRouteName() {
        assertEquals(200, status("/healthz", false));
        assertEquals(401, status("/api/action/provider_start", false));
        assertEquals(200, status("/api/action/provider_start", true));
        assertEquals(200, status("/api/action/catalog_import", true));
        assertEquals(400, status("/api/action/sample%20route", true));
        assertEquals(400, status("/api//action/sample", true));
    }
}
