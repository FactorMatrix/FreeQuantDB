package org.freequantdb.core.management;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.freequantdb.core.files.FileOperations;
import org.freequantdb.core.jobs.AsyncOperations;
import org.freequantdb.core.storage.LocalFileEvidence;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.springframework.stereotype.Service;

@Service
public final class RootSettings implements ManagementDomain {
    private static final List<String> POSITIVE = List.of("max_active", "connections_limit", "peer_timeout", "retry_interval");
    private static final List<String> NONNEGATIVE = List.of("upload_limit", "download_limit", "max_retries");
    private final Map<String, Object> defaults;
    private final ObjectMapper mapper;
    private final AsyncOperations jobs;

    public RootSettings(ObjectMapper mapper, AsyncOperations jobs) throws IOException {
        this.mapper = mapper;
        this.jobs = jobs;
        try (var stream = RootSettings.class.getResourceAsStream("/org/freequantdb/core/root-settings.json")) {
            defaults = mapper.readValue(stream, new TypeReference<>() {});
        }
    }

    @Override public Set<String> operations() {
        return Set.of("settings.read", "settings.write", "settings.remember_storage");
    }

    @Override public Object handle(String operation, Map<String, Object> args) {
        if (operation.equals("settings.read")) return settings(cast(args.get("saved")), Map.of());
        return jobs.submit(() -> {
            try {
                if (operation.equals("settings.remember_storage")) return remember(args);
                Path root = Path.of((String) args.get("root")).toAbsolutePath().normalize();
                Path file = LocalFileEvidence.checked(root, ".state/config.json");
                var values = settings(readDocument(file), cast(args.get("updates")));
                FileOperations.writeAtomic(file, mapper.writeValueAsBytes(values), false);
                return Map.of("settings", values);
            } catch (IOException error) {
                throw new IllegalArgumentException("Settings could not be saved: " + error.getMessage(), error);
            }
        });
    }

    private Map<String, Object> readDocument(Path file) throws IOException {
        try (var input = Files.newInputStream(file)) {
            Map<String, Object> document = mapper.readValue(input, new TypeReference<>() {});
            if (document == null) throw new IOException("Expected a settings object in " + file);
            return document;
        } catch (NoSuchFileException absent) {
            return new LinkedHashMap<>();
        }
    }

    private Map<String, Object> remember(Map<String, Object> args) throws IOException {
        Path file = Path.of((String) args.get("path")).toAbsolutePath().normalize();
        String root = (String) args.get("root"), alias = (String) args.get("alias");
        Object identity = args.get("identity");
        var document = readDocument(file);
        Object selected = document.get("data_dir");
        if (selected != null && (!(selected instanceof String name) || !Path.of(name).isAbsolute()))
            throw new IllegalArgumentException("data_dir must be an absolute path");
        var roots = new LinkedHashMap<>(cast(document.getOrDefault("data_roots", Map.of())));
        var aliases = new LinkedHashMap<>(cast(document.getOrDefault("data_aliases", Map.of())));
        if (roots.containsKey(root) && !Objects.equals(roots.get(root), identity))
            return Map.of("status", "different_storage");
        if (!alias.equals(root) && !Objects.equals(aliases.getOrDefault(alias, root), root))
            return Map.of("status", "different_alias");
        roots.put(root, identity);
        document.put("schema_version", 1);
        document.put("data_roots", roots);
        if (!alias.equals(root)) {
            aliases.put(alias, root);
            document.put("data_aliases", aliases);
        }
        if (Boolean.TRUE.equals(args.get("select"))) document.put("data_dir", root);
        FileOperations.writeAtomic(file, mapper.writeValueAsBytes(document), false);
        return Map.of("status", "ok");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> cast(Object value) {
        if (!(value instanceof Map<?, ?>)) throw new IllegalArgumentException("Expected a settings object");
        return (Map<String, Object>) value;
    }

    private Map<String, Object> settings(Map<String, Object> saved, Map<String, Object> updates) {
        var result = new LinkedHashMap<>(defaults);
        for (String key : defaults.keySet()) if (saved.containsKey(key)) result.put(key, saved.get(key));
        if (updates.isEmpty()) return result;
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
