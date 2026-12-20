package org.freequantdb.security;

import java.util.Map;
import java.util.Set;
import org.springframework.stereotype.Service;

/** Shared by local API clients and the workbench. Transports supply socket facts, never authorization decisions. */
@Service
public class GatewayPolicy {
    private static final Set<String> LOCAL_FILES = Set.of("local_delete", "local_delete_preview", "catalog_describe", "catalog_import");
    private static final Set<String> EASYTIER_HOST = Set.of(
            "easytier_profile_get", "easytier_profile_save",
            "easytier_network_list", "easytier_network_get", "easytier_network_save", "easytier_host_status",
            "easytier_host_start", "easytier_host_stop", "easytier_host_invite", "easytier_host_shared_auth",
            "easytier_host_credential_list", "easytier_host_credential_issue", "easytier_host_credential_revoke",
            "easytier_public_refresh", "easytier_public_status", "easytier_public_set", "easytier_client_profiles",
            "easytier_client_profile_get", "easytier_client_profile_save", "easytier_client_profile_remove");
    private static final Set<String> SEED_CONTROL = Set.of("easytier_seed_status", "easytier_seed_set");

    public record Request(String path, String host, String base, String origin, String fetchSite,
                          String peer, boolean forwarded, boolean container, boolean authenticated) {}

    public record Access(int status, Map<String,String> body, boolean local, boolean checkRoot, boolean needsGateway) {
        public Map<String,Boolean> capabilities(boolean linux) {
            return Map.of("easytier_can_manage", local, "local_data_can_delete", local,
                    "easytier_can_join_public", local, "easytier_can_host", local,
                    "easytier_can_isolate", local && linux);
        }
    }

    public Access authorize(Request request) {
        String path = request.path();
        // Match the same fixed ASCII route names as MVC. User values belong in the body or query.
        if (path == null || !path.startsWith("/") || path.contains("%") || path.contains(";")
                || path.contains("//") || path.contains("/../") || path.contains("/./"))
            return denied(400, "Invalid request path");
        boolean local = !request.container() && !request.forwarded()
                && ("127.0.0.1".equals(request.peer()) || "::1".equals(request.peer()));
        if (path.startsWith("/api/action/")) {
            var name = path.substring("/api/action/".length()).replaceFirst("/+$", "");
            // Seed administration belongs to its isolated control socket, never the web listener.
            if (SEED_CONTROL.contains(name) || !local &&
                    (LOCAL_FILES.contains(name) || EASYTIER_HOST.contains(name) || name.startsWith("storage_")))
                return new Access(404, Map.of("detail", "Not Found"), false, false, false);
        }
        if (!"127.0.0.1".equals(request.host()) && !"localhost".equals(request.host()))
            return denied(403, "Local host required");
        String origin = request.origin();
        if (origin != null && !origin.isEmpty() && !origin.equals(request.base()))
            return denied(403, "Cross-origin control is disabled");
        if ("cross-site".equals(request.fetchSite())) return denied(403, "Cross-site access is disabled");
        if (path.startsWith("/api/") && !request.authenticated()) return denied(401, "Service token required");
        boolean asset = path.startsWith("/static/");
        return new Access(200, Map.of(), local, !asset,
                path.equals("/") || asset || path.startsWith("/api/console/") || path.startsWith("/api/query"));
    }

    private static Access denied(int status, String error) {
        return new Access(status, Map.of("error", error), false, false, false);
    }
}
