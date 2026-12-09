package org.freequantdb.core.management;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.springframework.stereotype.Service;

@Service
public final class RootSettings implements ManagementDomain {
    private static final List<String> POSITIVE = List.of("max_active", "connections_limit", "peer_timeout", "retry_interval");
    private static final List<String> NONNEGATIVE = List.of("upload_limit", "download_limit", "max_retries");
    private final Map<String, Object> defaults;

    public RootSettings(ObjectMapper mapper) throws IOException {
        try (var stream = RootSettings.class.getResourceAsStream("/org/freequantdb/core/root-settings.json")) {
            defaults = mapper.readValue(stream, new TypeReference<>() {});
        }
    }

    @Override public Set<String> operations() { return Set.of("settings.read", "settings.update"); }

    @Override public Object handle(String operation, Map<String, Object> args) {
        var result = new LinkedHashMap<>(defaults);
        var saved = (Map<?, ?>) args.get("saved");
        for (String key : defaults.keySet()) if (saved.containsKey(key)) result.put(key, saved.get(key));
        if (operation.equals("settings.read")) return result;
        @SuppressWarnings("unchecked")
        var updates = (Map<String, Object>) args.get("updates");
        var unknown = new TreeSet<>(updates.keySet());
        unknown.removeAll(defaults.keySet());
        if (!unknown.isEmpty()) throw new IllegalArgumentException("Unknown settings: " +
                unknown.stream().map(k -> "'" + k + "'").collect(Collectors.joining(", ", "[", "]")));
        for (String key : POSITIVE) checkInteger(updates, key, 1);
        for (String key : NONNEGATIVE) checkInteger(updates, key, 0);
        for (String key : List.of("auto_seed", "easytier_public_enabled"))
            if (updates.containsKey(key) && !(updates.get(key) instanceof Boolean))
                throw new IllegalArgumentException(key + " must be boolean");
        if (updates.containsKey("easytier_profile_id") && !(updates.get("easytier_profile_id") instanceof String id
                && id.matches("public|[0-9a-f]{32}"))) throw new IllegalArgumentException("EasyTier 组网配置编号无效。");
        if (updates.containsKey("peer_nodes")) checkNodes(updates.get("peer_nodes"));
        result.putAll(updates);
        return result;
    }

    private static void checkInteger(Map<String, Object> updates, String key, int minimum) {
        if (!updates.containsKey(key)) return;
        Object value = updates.get(key);
        // Python's legacy settings accepted bool as the integer 0 or 1.
        long n = value instanceof Boolean b ? (b ? 1 : 0) : value instanceof Integer || value instanceof Long ?
                ((Number) value).longValue() : -1;
        if (n < minimum) throw new IllegalArgumentException(key +
                (minimum == 0 ? " must be a nonnegative integer" : " must be a positive integer"));
    }

    private static void checkNodes(Object value) {
        if (!(value instanceof List<?> rows)) throw new IllegalArgumentException("Peer nodes must be a list of node records");
        var seen = new HashSet<List<?>>();
        for (Object row : rows) {
            if (!(row instanceof Map<?, ?> n) || !n.keySet().equals(Set.of("ip", "port", "enabled", "note")))
                throw new IllegalArgumentException("Invalid peer node fields");
            if (!(n.get("port") instanceof Integer port) || port < 1 || port > 65535)
                throw new IllegalArgumentException("Peer port must be 1..65535");
            if (!(n.get("enabled") instanceof Boolean)) throw new IllegalArgumentException("Peer enabled must be a boolean");
            if (!(n.get("note") instanceof String note) || note.codePointCount(0, note.length()) > 240)
                throw new IllegalArgumentException("Peer note must be a string of at most 240 characters");
            if (!seen.add(List.of(n.get("ip"), port))) throw new IllegalArgumentException("Duplicate peer node");
        }
    }
}
