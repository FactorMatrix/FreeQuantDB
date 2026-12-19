package org.freequantdb.security;

import java.util.Collection;
import java.util.List;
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
    private static final Set<String> RESIDENT_COMMANDS = Set.of("gateway_open", "background_activate", "sync",
            "sdk_download", "download_package", "provider_start", "job_submit");

    public Object gatewayAccess(Map<String, Object> args) {
        return gatewayPolicy(Step.ACCESS, args);
    }

    public Object gatewayStorage(Map<String, Object> args) {
        return gatewayPolicy(Step.STORAGE, args);
    }

    public Object gatewayCapabilities(Map<String, Object> args) {
        return gatewayPolicy(Step.CAPABILITIES, args);
    }

    public Object gatewayAction(Map<String, Object> args) {
        return gatewayPolicy(Step.ACTION, args);
    }

    private enum Step {
        ACCESS, WORKER, STORAGE, CAPABILITIES,
        ACTION, SWITCH_ROOT
    }

    private Object gatewayPolicy(Step operation, Map<String, Object> args) {
        if (operation == Step.ACTION) {
            String action = (String) args.get("name");
            if (action.equals("gateway_background_start") && Boolean.TRUE.equals(args.get("container")))
                throw new IllegalArgumentException("A container gateway uses its own startup and access settings");
            if (action.equals("overview_refresh") && Boolean.TRUE.equals(args.get("overview")) &&
                    !((Map<?, ?>) args.get("body")).isEmpty()) throw new IllegalArgumentException("校验本地数据无需额外参数。");
            if (action.startsWith("storage_")) return "storage";
            if (SEED_CONTROL.contains(action)) return "seed";
            return switch (action) {
                case "shutdown", "gateway_open", "gateway_background_start", "gateway_background_stop", "background_release",
                     "gateway_heartbeat", "gateway_close" -> action;
                case "overview_refresh" -> Boolean.TRUE.equals(args.get("overview")) ? action : "dispatch";
                default -> "dispatch";
            };
        }
        if (operation == Step.SWITCH_ROOT) {
            if (Boolean.TRUE.equals(args.get("same"))) return "current";
            if (Boolean.TRUE.equals(args.get("nested"))) throw new IllegalArgumentException("请选择与当前数据根目录独立的文件夹。");
            return "switch";
        }
        if (operation == Step.CAPABILITIES) {
            boolean host = Boolean.FALSE.equals(args.get("container"));
            return Map.of("easytier_can_manage", host, "local_data_can_delete", Boolean.TRUE.equals(args.get("local")),
                    "easytier_can_manage_seed", Boolean.TRUE.equals(args.get("seed")),
                    "easytier_can_join_public", host && Boolean.TRUE.equals(args.get("public")),
                    "easytier_can_host", host && Boolean.TRUE.equals(args.get("hosts")),
                    "easytier_can_isolate", host && "linux".equals(args.get("platform")));
        }
        if (operation == Step.STORAGE) {
            if (Boolean.TRUE.equals(args.get("container")) || !Boolean.TRUE.equals(args.get("gateway"))) return "forbidden";
            String name = (String) args.get("operation");
            var fields = (List<?>) args.get("fields");
            if ((Set.of("choose", "open").contains(name) && fields.isEmpty()) ||
                    (Set.of("list", "switch").contains(name) && fields.equals(List.of("path")))) return name;
            throw new IllegalArgumentException("文件夹操作或参数无效。");
        }
        if (operation == Step.WORKER) {
            String name = (String) args.get("name");
            var options = (Map<?, ?>) args.get("options");
            return switch (name) {
                case "source_fetch" -> Boolean.TRUE.equals(options.get("background")) && Boolean.FALSE.equals(options.get("dry_run"));
                case "repair" -> Boolean.FALSE.equals(options.get("dry_run"));
                case "task" -> "resume".equals(options.get("operation")) || "retry".equals(options.get("operation"));
                default -> RESIDENT_COMMANDS.contains(name);
            };
        }
        String path = (String) args.get("path");
        // The filter sees the original URI, MVC matches decoded path segments.
        // Route names are fixed ASCII. Dataset names and file paths travel as parameters.
        if (path == null || !path.startsWith("/") || path.contains("%") || path.contains(";")
                || path.contains("//") || path.contains("/../") || path.contains("/./"))
            return denied(400, "Invalid request path");
        boolean container = Boolean.TRUE.equals(args.get("container"));
        String peer = Boolean.TRUE.equals(args.get("forwarded")) ? null : (String) args.get("peer");
        boolean local = !container && ("127.0.0.1".equals(peer) || "::1".equals(peer));
        boolean seed = peer != null && ((Collection<?>) args.getOrDefault("seedPeers", List.of())).contains(peer);
        if (path.startsWith("/api/action/")) {
            var name = path.substring("/api/action/".length()).replaceFirst("/+$", "");
            if (LOCAL_FILES.contains(name) && !local || EASYTIER_HOST.contains(name) && !local
                    || SEED_CONTROL.contains(name) && !seed) {
                return Map.of("status", 404, "body", Map.of("detail", "Not Found"));
            }
        }
        if (!"127.0.0.1".equals(args.get("host")) && !"localhost".equals(args.get("host"))) {
            return denied(403, "Local host required");
        }
        if (args.get("origin") instanceof String origin && !origin.isEmpty() && !origin.equals(args.get("base"))) {
            return denied(403, "Cross-origin control is disabled");
        }
        if ("cross-site".equals(args.get("fetchSite"))) return denied(403, "Cross-site access is disabled");
        if (path.startsWith("/api/") && !Boolean.TRUE.equals(args.get("authenticated"))) {
            return denied(401, "Service token required");
        }
        boolean asset = path.startsWith("/static/");
        return Map.of("status", 200, "local", local, "seed", seed, "checkRoot", !asset,
                "needsGateway", path.equals("/") || asset || path.startsWith("/api/console/") || path.startsWith("/api/query"));
    }

    private static Map<String, Object> denied(int status, String error) {
        return Map.of("status", status, "body", Map.of("error", error));
    }
}
