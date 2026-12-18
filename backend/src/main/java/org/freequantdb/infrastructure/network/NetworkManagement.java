package org.freequantdb.infrastructure.network;

import org.freequantdb.interfaces.sdk.ManagementDomain;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Plan peer configuration changes and EasyTier host/client transitions without touching native processes or credentials. */
@Service
public class NetworkManagement implements ManagementDomain {
    private final ObjectMapper mapper;

    public NetworkManagement(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public Set<String> operations() {
        return Set.of("network.nodes", "network.priority", "network.client", "network.host", "network.client_request");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "network.nodes", "network.priority" ->
                    change(mapper.convertValue(args, Change.class), operation.equals("network.nodes"));
            case "network.client" -> client(mapper.convertValue(args, Client.class));
            case "network.client_request" -> clientRequest(args);
            case "network.host" -> host(mapper.convertValue(args, Host.class));
            default -> throw new IllegalArgumentException("Unknown network operation");
        };
    }

    private record Change(String action, List<Map<String, Object>> current, Map<String, Object> item) {}

    private static List<Map<String, Object>> change(Change change, boolean node) {
        if (!Set.of("set", "remove", "enable").contains(change.action())) {
            throw new IllegalArgumentException("Unknown network configuration action");
        }
        List<Map<String, Object>> updated = new ArrayList<>();
        Map<String, Object> item = change.item();
        boolean found = false;
        for (Map<String, Object> current : change.current()) {
            boolean same = item.get("ip").equals(current.get("ip"))
                    && (!node || Objects.equals(item.get("port"), current.get("port")));
            if (same && change.action().equals("enable") && !found) {
                var row = new LinkedHashMap<>(current);
                row.put("enabled", item.get("enabled"));
                updated.add(row);
                found = true;
            } else if (!same || change.action().equals("enable")) {
                updated.add(current);
            }
        }
        if (change.action().equals("set")) updated.add(item);
        if (change.action().equals("enable") && !found) {
            throw new IllegalArgumentException(node ? "Unknown peer node" : "Unknown priority rule");
        }
        return updated;
    }

    private record Client(boolean supported, Object enable, String requestedProfile, String currentProfile,
                          boolean enabled, boolean active) {}

    @SuppressWarnings("unchecked")
    private static Map<String, Object> clientRequest(Map<String, Object> args) {
        String action = (String) args.get("action");
        Map<String, Object> options = (Map<String, Object>) args.get("options");
        switch (action) {
            case "join" -> {
                if (!(options.get("enabled") instanceof Boolean)
                        || !Set.of("enabled", "profile_id").containsAll(options.keySet())) {
                    throw new IllegalArgumentException("请选择是否加入 EasyTier 组网。");
                }
                if (options.containsKey("profile_id") && !(options.get("profile_id") instanceof String)) {
                    throw new IllegalArgumentException("请选择 EasyTier 组网配置。");
                }
            }
            case "list" -> {
                if (!options.isEmpty()) throw new IllegalArgumentException("读取组网配置列表无需提交参数。");
                requireProfileSupport(args);
            }
            case "get", "remove" -> {
                requireProfileSupport(args);
                requireProfileId(options, Set.of("id"));
            }
            case "save" -> requireProfileSupport(args);
            case "id" -> requireProfileId(options, Set.of("id"));
            case "revoke" -> {
                if (!options.keySet().equals(Set.of("id", "credential_id"))) {
                    throw new IllegalArgumentException("请选择要撤销的凭据。");
                }
                requireProfileId(options, Set.of("id", "credential_id"));
            }
            default -> throw new IllegalArgumentException("Unknown EasyTier client request");
        }
        return options;
    }

    private static void requireProfileSupport(Map<String, Object> args) {
        if (!Boolean.TRUE.equals(args.get("supported"))) {
            throw new IllegalArgumentException("此组网配置用于 Windows 下载端。");
        }
    }

    private static void requireProfileId(Map<String, Object> options, Set<String> fields) {
        if (!options.keySet().equals(fields) || !(options.get("id") instanceof String)) {
            throw new IllegalArgumentException("请选择组网配置。");
        }
    }

    private static Map<String, Object> client(Client state) {
        if (!state.supported()) throw new IllegalArgumentException("本机加入组网适用于 Windows 和 Linux。");
        if (!(state.enable() instanceof Boolean enable)) throw new IllegalArgumentException("组网开关需要布尔值。");
        boolean explicit = state.requestedProfile() != null;
        String selected = explicit ? state.requestedProfile() : state.currentProfile();
        if (enable && state.enabled() && !explicit && state.active()) return Map.of("action", "none");
        String profileRead = "none";
        if (!selected.equals("public")) {
            if (enable) profileRead = "load";
            else if (explicit) profileRead = "check";
        }
        return Map.of("action", enable ? "start" : "disable", "profile", selected, "profileRead", profileRead);
    }

    private record Host(String action, boolean supported, boolean closing, boolean known, boolean alive) {}

    private static String host(Host state) {
        if ("start".equals(state.action())) {
            if (!state.supported()) throw new IllegalArgumentException("本机组网做种适用于 Windows 和 Linux。");
            if (state.closing()) throw new IllegalArgumentException("服务正在关闭。");
            return state.alive() ? "none" : "launch";
        }
        if ("stop".equals(state.action())) {
            if (state.alive()) return "signal";
            return state.known() ? "mark_stopped" : "none";
        }
        throw new IllegalArgumentException("Unknown EasyTier host action");
    }
}
