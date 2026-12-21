package org.freequantdb.security;

import java.util.Map;
import org.springframework.stereotype.Service;

/** Shared by local API clients and the workbench. Transports supply socket facts, never authorization decisions. */
@Service
public class GatewayPolicy {

    private final String httpsOrigin;

    public GatewayPolicy() {
        this(System.getenv("FQDB_GATEWAY_ORIGIN"));
    }

    GatewayPolicy(String origin) {
        httpsOrigin = origin == null ? "" : origin.strip();
        if (httpsOrigin.isEmpty()) return;
        var uri = java.net.URI.create(httpsOrigin);
        if (uri.getHost() == null || uri.getUserInfo() != null || !httpsOrigin.equals("https://" + uri.getRawAuthority()))
            throw new IllegalArgumentException("FQDB_GATEWAY_ORIGIN requires an exact HTTPS origin without a path");
    }

    /** Only a locally configured TLS endpoint can change the browser origin, never proxy headers. */
    public boolean httpsProxy(String authority) {
        return httpsOrigin.equals("https://" + authority);
    }

    private static boolean acceptedHost(String host) {
        if (host == null || host.isBlank()) return false;
        if (host.startsWith("[") && host.endsWith("]") && host.contains(":"))
            host = host.substring(1, host.length() - 1);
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

    public record Access(int status, Map<String,String> body, boolean management, boolean checkRoot, boolean needsGateway) {
        public Map<String,Boolean> capabilities(boolean linux) {
            return Map.of("easytier_can_manage", management, "local_data_can_delete", management,
                    "easytier_can_join_public", management, "easytier_can_host", management,
                    "easytier_can_isolate", management && linux);
        }
    }

    public Access authorize(Request request) {
        String path = request.path();
        // Match the same fixed ASCII route names as MVC. User values belong in the body or query.
        if (path == null || !path.startsWith("/") || path.contains("%") || path.contains(";")
                || path.contains("//") || path.contains("/../") || path.contains("/./"))
            return denied(400, "Invalid request path");
        if (!acceptedHost(request.host()) && (httpsOrigin.isEmpty() || !httpsOrigin.equals(request.base()))) return denied(403, "Untrusted host");
        // A proxy header or socket address never grants authority. Management requires
        // either the owner's bearer token or its separately issued browser session.
        boolean management = request.authenticated();
        String origin = request.origin();
        if (origin != null && !origin.isEmpty() && !origin.equals(request.base()))
            return denied(403, "Cross-origin control is disabled");
        if ("cross-site".equals(request.fetchSite())) return denied(403, "Cross-site access is disabled");
        if (path.startsWith("/api/") && !request.authenticated()) return denied(401, "Service token required");
        boolean asset = path.startsWith("/static/");
        return new Access(200, Map.of(), management, !asset,
                path.equals("/") || asset || path.startsWith("/api/console/") || path.startsWith("/api/query"));
    }

    private static Access denied(int status, String error) {
        return new Access(status, Map.of("error", error), false, false, false);
    }
}
