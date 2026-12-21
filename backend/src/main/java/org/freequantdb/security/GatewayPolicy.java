package org.freequantdb.security;

import java.util.Map;
import java.util.Set;
import org.springframework.stereotype.Service;

/** Shared by local API clients and the workbench. Transports supply socket facts, never authorization decisions. */
@Service
public class GatewayPolicy {

    private static final Set<String> SENSITIVE = Set.of("local_delete", "local_delete_preview", "catalog_describe", "catalog_import");

    private static boolean acceptedHost(String host) {
        if (host == null || host.isBlank()) return false;
        if (host.equalsIgnoreCase("localhost")) return true;
        // Numeric addresses permit LAN and container access without trusting arbitrary DNS names.
        if (host.indexOf(':') >= 0) return host.matches("[0-9a-fA-F:.]+") && host.contains(":");
        String[] parts = host.split("\\.", -1);
        if (parts.length != 4) return false;
        for (String part : parts) {
            if (!part.matches("[0-9]{1,3}") || Integer.parseInt(part) > 255) return false;
        }
        return true;
    }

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
        if (!acceptedHost(request.host())) return denied(403, "Untrusted host");
        if (request.forwarded() && !Boolean.parseBoolean(System.getenv("FQDB_TRUST_PROXY"))
                && path.startsWith("/api/action/")) {
            String action = path.substring("/api/action/".length()).replaceFirst("/+$", "");
            if (action.startsWith("storage_") || action.startsWith("easytier_") || SENSITIVE.contains(action))
                return new Access(404, Map.of("detail", "Not Found"), false, false, false);
        }
        boolean local = true;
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
