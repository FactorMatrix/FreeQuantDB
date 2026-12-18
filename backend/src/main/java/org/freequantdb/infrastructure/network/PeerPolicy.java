package org.freequantdb.infrastructure.network;

import org.freequantdb.interfaces.sdk.ManagementDomain;

import java.math.BigInteger;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.springframework.stereotype.Service;

/** Convert native observations to sharing policy and workbench status. */
@Service
public class PeerPolicy implements ManagementDomain {
    private static final int RULE_LIMIT = 256;
    private static final String LIVE = "current_live_connections";
    private static final String INACTIVE = "native_session_not_running";
    private static final Set<String> PRIORITY_FIELDS = Set.of("ip", "level", "enabled", "note");

    @Override
    public Set<String> operations() {
        return Set.of("peers.ip", "peers.upload_limit", "peers.settings", "peers.endpoint", "peers.priority_view",
                "peers.priority_levels", "peers.priority_rule", "peers.priority_rules");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "peers.ip" -> IpAddress.canonical(args.get("ip"));
            case "peers.upload_limit" -> uploadLimit(args);
            case "peers.settings" -> settings(args);
            case "peers.endpoint" -> endpoint(args);
            case "peers.priority_view" -> view(args);
            case "peers.priority_levels" -> levels(rows(args.get("rules")));
            case "peers.priority_rule" -> priorityRule(args);
            case "peers.priority_rules" -> priorityRules(args);
            default -> throw new IllegalArgumentException("Unknown peer operation: " + operation);
        };
    }

    public static Map<String, Object> uploadLimit(Map<String, Object> args) {
        boolean receiving = Boolean.TRUE.equals(args.get("receiving"));
        return Map.of("effective_upload_limit", receiving ? 0 : args.get("seed_limit"),
                "upload_limit_mode", receiving ? "downloading" : "seeding");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> fields(Object value) {
        return (Map<String, Object>) value;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> rows(Object value) {
        return (List<Map<String, Object>>) value;
    }

    private static Map<String, Object> settings(Map<String, Object> args) {
        Map<String, Object> updates = fields(args.get("updates"));
        Map<String, Object> current = fields(args.get("current"));
        if (updates.containsKey("easytier_public_enabled") || updates.containsKey("easytier_profile_id")) {
            throw new IllegalArgumentException("Use the local gateway EasyTier controls to choose, join or leave a network");
        }
        if (Boolean.TRUE.equals(args.get("overlay"))
                && (updates.containsKey("listen") || updates.containsKey("discovery"))) {
            throw new IllegalArgumentException("The isolated overlay worker owns its BT listener and discovery settings");
        }
        if (updates.containsKey("discovery") && !(updates.get("discovery") instanceof Boolean)) {
            throw new IllegalArgumentException("Discovery must be boolean");
        }
        boolean listener = updates.containsKey("listen") && !Objects.equals(updates.get("listen"), current.get("listen"));
        boolean discovery = updates.containsKey("discovery")
                && !Objects.equals(updates.get("discovery"), current.get("discovery"));
        if ((listener || discovery) && Boolean.TRUE.equals(args.get("active"))) {
            throw new IllegalArgumentException("Stop active BitTorrent work before changing listen or discovery");
        }
        return Map.of("network_changed", listener || discovery, "listen_changed", listener);
    }

    private static Map<String, Object> endpoint(Map<String, Object> args) {
        if (args.get("port") instanceof Number port && (port.doubleValue() <= 0 || port.doubleValue() >= 65536)) {
            throw new IllegalArgumentException("Peer port must be 1..65535");
        }
        if (args.containsKey("enabled") && !(args.get("enabled") instanceof Boolean)) {
            throw new IllegalArgumentException("enabled must be boolean");
        }
        var result = new LinkedHashMap<>(args);
        result.put("ip", IpAddress.canonical(args.get("ip")));
        return result;
    }

    private static Map<String, Object> priorityRule(Map<String, Object> rule) {
        if (!(rule.get("ip") instanceof String ip) || !PRIORITY_FIELDS.containsAll(rule.keySet())) {
            throw new IllegalArgumentException("Invalid IP priority rule fields");
        }
        Object level = rule.getOrDefault("level", "high");
        Object enabled = rule.getOrDefault("enabled", true);
        Object note = rule.getOrDefault("note", "");
        if (!"normal".equals(level) && !"high".equals(level)) {
            throw new IllegalArgumentException("Priority level must be 'normal' or 'high'");
        }
        if (!(enabled instanceof Boolean)) {
            throw new IllegalArgumentException("Priority enabled must be a boolean");
        }
        if (!(note instanceof String text) || text.codePointCount(0, text.length()) > 240) {
            throw new IllegalArgumentException("Priority note must be a string of at most 240 characters");
        }
        return Map.of("ip", IpAddress.canonical(ip), "level", level, "enabled", enabled, "note", note);
    }

    private static List<Map<String, Object>> priorityRules(Map<String, Object> args) {
        if (!(args.get("rules") instanceof List<?> input) || input.size() > RULE_LIMIT) {
            throw new IllegalArgumentException("At most " + RULE_LIMIT + " IP priority rules are supported");
        }
        List<Map<String, Object>> result = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (Object item : input) {
            if (!(item instanceof Map<?, ?>)) throw new IllegalArgumentException("Invalid IP priority rule fields");
            Map<String, Object> rule = priorityRule(fields(item));
            if (!seen.add((String) rule.get("ip"))) {
                throw new IllegalArgumentException("Duplicate IP priority rule");
            }
            result.add(rule);
        }
        result.sort(Comparator.<Map<String, Object>, Boolean>comparing(rule -> ((String) rule.get("ip")).contains(":"))
                .thenComparing(rule -> addressNumber((String) rule.get("ip"))));
        return result;
    }

    private static BigInteger addressNumber(String address) {
        if (!address.matches("[0-9.]+|[0-9a-f:]+") || (!address.contains(".") && !address.contains(":"))) {
            throw new IllegalArgumentException("Target must be an IPv4 or IPv6 address, not a host name or network");
        }
        try {
            return new BigInteger(1, InetAddress.getByName(address).getAddress());
        } catch (UnknownHostException error) {
            throw new IllegalArgumentException("Target must be an IPv4 or IPv6 address, not a host name or network");
        }
    }

    private static Map<String, String> levels(List<Map<String, Object>> rules) {
        Map<String, String> result = new HashMap<>();
        for (Map<String, Object> rule : rules) {
            if (Boolean.TRUE.equals(rule.get("enabled"))) {
                result.put((String) rule.get("ip"), (String) rule.get("level"));
            }
        }
        return result;
    }

    private record State(String name, String reason) {}

    private static State ruleState(Map<String, Object> rule, boolean active, boolean connected,
                                   boolean pending, long limit, boolean localException) {
        if (!active) return new State("inactive", INACTIVE);
        State reconnect = new State("pending_reconnect", "existing_connection_keeps_previous_class");
        if (!Boolean.TRUE.equals(rule.get("enabled"))) {
            return pending ? reconnect : new State("disabled", "rule_disabled");
        }
        if ("normal".equals(rule.get("level"))) {
            return pending ? reconnect : new State("normal", "normal_priority");
        }
        if (limit <= 0) return new State("waiting_rate_limit", "global_upload_limit_disabled");
        if (localException) return new State("local_limit_exception", "local_network_limit_exception_enabled");
        if (pending) return reconnect;
        if (!connected) return new State("waiting_connection", "target_not_connected");
        return new State("active", "native_peer_class_for_new_connection");
    }

    private static Map<String, Object> view(Map<String, Object> args) {
        boolean active = Boolean.TRUE.equals(args.get("active"));
        long limit = ((Number) args.get("global_upload_limit")).longValue();
        List<Map<String, Object>> rules = rows(args.get("rules"));
        Map<String, String> desired = levels(rules);
        List<Map<String, Object>> connections = new ArrayList<>();
        List<Map<String, Object>> reconnect = new ArrayList<>();
        Map<String, List<Map<String, Object>>> grouped = new HashMap<>();
        if (active) {
            for (Map<String, Object> observed : rows(args.get("connections"))) {
                Map<String, Object> peer = new LinkedHashMap<>(observed);
                String ip = (String) peer.get("ip");
                String level = desired.getOrDefault(ip, "normal");
                boolean pending = !Objects.equals(peer.get("assigned_level"), level);
                peer.put("desired_level", level);
                peer.put("pending_reconnect", pending);
                connections.add(peer);
                grouped.computeIfAbsent(ip, key -> new ArrayList<>()).add(peer);
                if (pending) reconnect.add(peer);
            }
        }
        Map<String, Object> result = new LinkedHashMap<>();
        List<Map<String, Object>> presented = new ArrayList<>();
        for (Map<String, Object> rule : rules) {
            Map<String, Object> view = new LinkedHashMap<>(rule);
            boolean exception = Boolean.TRUE.equals(view.remove("local_exception"));
            List<Map<String, Object>> peers = grouped.getOrDefault(rule.get("ip"), List.of());
            boolean pending = peers.stream().anyMatch(peer -> Boolean.TRUE.equals(peer.get("pending_reconnect")));
            boolean connected = !peers.isEmpty();
            State state = ruleState(rule, active, connected, pending, limit, exception);
            view.put("state", state.name());
            view.put("reason", state.reason());
            view.put("effective", "active".equals(state.name()));
            view.put("connected", connected);
            view.put("connections", peers.size());
            view.put("pending_reconnect", pending);
            view.put("upload_rate", connected ? sum(peers, "upload_rate") : null);
            view.put("uploaded", connected ? sum(peers, "uploaded") : null);
            if (active) {
                view.put("statistics_scope", LIVE);
                view.put("lifetime_uploaded", null);
            }
            presented.add(view);
        }
        result.put("rules", presented);
        result.put("global_upload_limit", limit);
        result.put("connections", connections);
        result.put("pending_reconnect", reconnect);
        result.put("rule_limit", RULE_LIMIT);
        result.put("peer_classes_used", active ? 1 : 0);
        result.put("statistics_scope", LIVE);
        if (!active) {
            result.put("effective", false);
            result.put("reason", INACTIVE);
        }
        return result;
    }

    private static long sum(List<Map<String, Object>> rows, String property) {
        return rows.stream().mapToLong(row -> ((Number) row.get(property)).longValue()).sum();
    }
}
