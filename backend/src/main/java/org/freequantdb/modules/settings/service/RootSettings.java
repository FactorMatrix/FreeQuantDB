package org.freequantdb.modules.settings.service;

import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Instant;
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
public final class RootSettings {
    private static final List<String> POSITIVE = List.of("max_active", "connections_limit", "peer_timeout", "retry_interval");
    private static final List<String> NONNEGATIVE = List.of("upload_limit", "download_limit", "max_retries", "hot_set_size");
    private static final long RACY_CLEAN_NANOS = 1_000_000_000L;
    private final Map<String, Object> defaults;
    private final ObjectMapper mapper;

    public RootSettings(ObjectMapper mapper) throws IOException {
        this.mapper = mapper;
        try (var stream = RootSettings.class.getResourceAsStream("/org/freequantdb/core/root-settings.json")) {
            defaults = mapper.readValue(stream, new TypeReference<>() {});
        }
    }

    private record Cached(List<Number> stamp, byte[] bytes, Map<String, Object> settings, boolean ownedWrite, long checkedAt) {}
    private final Map<Path, Cached> recent = new LinkedHashMap<>(32, 0.75f, true);

    public Map<String, Object> readAt(Path file) throws IOException {
        return readAt(file, 0L);
    }

    /** Reuse a recently validated settings snapshot on high-frequency read paths (e.g. network mounts). */
    public Map<String, Object> readAtRecently(Path file, long maxAgeNanos) throws IOException {
        return readAt(file, Math.max(0L, maxAgeNanos));
    }

    private Map<String, Object> readAt(Path file, long maxAgeNanos) throws IOException {
        Path key = file.toAbsolutePath().normalize();
        long now = System.nanoTime();
        if (maxAgeNanos > 0) {
            synchronized (recent) {
                Cached cached = recent.get(key);
                if (cached != null && now - cached.checkedAt() < maxAgeNanos) return cached.settings();
            }
        }
        List<Number> stamp = LocalFileEvidence.stamp(key);
        if (stamp == null) return defaults;
        synchronized (recent) {
            Cached cached = recent.get(key);
            if (cached != null && stamp.equals(cached.stamp()) && (cached.ownedWrite() || racyClean(stamp))) {
                recent.put(key, new Cached(cached.stamp(), cached.bytes(), cached.settings(), cached.ownedWrite(), now));
                return cached.settings();
            }
        }
        byte[] bytes;
        try { bytes = Files.readAllBytes(key); }
        catch (NoSuchFileException missing) { return defaults; }
        synchronized (recent) {
            Cached cached = recent.get(key);
            if (cached != null && java.util.Arrays.equals(cached.bytes(), bytes)) {
                recent.put(key, new Cached(stamp, cached.bytes(), cached.settings(), false, now));
                return cached.settings();
            }
            var merged = settings(decode(bytes), Map.of());
            recent.put(key, new Cached(stamp, bytes, merged, false, now));
            if (recent.size() > 32) recent.remove(recent.keySet().iterator().next());
            return merged;
        }
    }

    private static boolean racyClean(List<Number> stamp) {
        long mtimeNanos = stamp.get(3).longValue();
        long nowNanos = Instant.now().getEpochSecond() * 1_000_000_000L + Instant.now().getNano();
        return nowNanos - mtimeNanos >= RACY_CLEAN_NANOS;
    }

    private Map<String, Object> decode(byte[] bytes) throws IOException {
        Map<String, Object> document = mapper.readerFor(new TypeReference<Map<String, Object>>() {})
                .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readValue(bytes);
        if (document == null) throw new IOException("Expected a settings object");
        return document;
    }

    public Map<String, Object> writeAt(Path file, Map<String, Object> updates) throws IOException {
        return writeAt(file, readDocument(file), updates);
    }

    public Map<String, Object> writeAt(Path file, Map<String, Object> saved, Map<String, Object> updates) throws IOException {
        Path key = file.toAbsolutePath().normalize();
        var values = settings(saved, updates);
        byte[] encoded = mapper.writeValueAsBytes(values);
        FileOperations.writeAtomic(key, encoded, false);
        List<Number> stamp = LocalFileEvidence.stamp(key);
        if (stamp != null) {
            synchronized (recent) {
                recent.put(key, new Cached(stamp, encoded, values, true, System.nanoTime()));
                if (recent.size() > 32) recent.remove(recent.keySet().iterator().next());
            }
        }
        return values;
    }

    public byte[] defaultDocument() throws IOException { return mapper.writeValueAsBytes(defaults); }

    private Map<String, Object> readDocument(Path file) throws IOException {
        try {
            return decode(Files.readAllBytes(file));
        } catch (NoSuchFileException absent) {
            return new LinkedHashMap<>();
        }
    }

    public Map<String, Object> remember(Map<String, Object> args) throws IOException {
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
        for (String key : List.of("discovery", "provider", "auto_seed", "easytier_public_enabled", "legacy_rotation", "auto_upgrade", "ssh_use_agent"))
            if (updates.containsKey(key) && !(updates.get(key) instanceof Boolean))
                throw new IllegalArgumentException(key + " must be boolean");
        if (updates.containsKey("execution_mode") && !(updates.get("execution_mode") instanceof String em
                && Set.of("local", "ssh").contains(em)))
            throw new IllegalArgumentException("execution_mode must be 'local' or 'ssh'");
        if (updates.containsKey("ssh_port")) {
            checkInteger(updates, "ssh_port", 1);
            if (((Number) updates.get("ssh_port")).intValue() > 65535)
                throw new IllegalArgumentException("ssh_port must be 1..65535");
        }
        if (updates.containsKey("io_concurrency")) {
            checkInteger(updates, "io_concurrency", 1);
            if (((Number) updates.get("io_concurrency")).intValue() > 8)
                throw new IllegalArgumentException("io_concurrency must be 1..8");
        }
        for (String key : List.of("ssh_host", "ssh_user", "ssh_key_path", "remote_root", "worker_path", "worker_java_path")) {
            if (updates.containsKey(key)) {
                if (!(updates.get(key) instanceof String s) || s.length() > 512
                        || s.codePoints().anyMatch(Character::isISOControl))
                    throw new IllegalArgumentException(key + " must be a string without control characters (<= 512 chars)");
            }
        }
        if (updates.containsKey("upgrade_channel") && !(updates.get("upgrade_channel") instanceof String ch
                && Set.of("stable", "beta").contains(ch)))
            throw new IllegalArgumentException("upgrade_channel must be 'stable' or 'beta'");
        if (updates.containsKey("network_profile") && !(updates.get("network_profile") instanceof String profile
                && Set.of("home", "server").contains(profile)))
            throw new IllegalArgumentException("network_profile must be 'home' or 'server'");
        if (updates.containsKey("easytier_profile_id") && !(updates.get("easytier_profile_id") instanceof String id
                && id.matches("public|[0-9a-f]{32}"))) throw new IllegalArgumentException("EasyTier 组网配置编号无效。");
        result.putAll(updates);
        if (updates.containsKey("listen")) result.put("listen",
                org.freequantdb.infrastructure.network.ListenAddress.parse(updates.get("listen")).toString());
        if (updates.containsKey("peer_nodes")) result.put("peer_nodes", nodes(updates.get("peer_nodes")));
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

    private static List<Map<String, Object>> nodes(Object value) {
        if (!(value instanceof List<?> rows)) throw new IllegalArgumentException("Peer nodes must be a list of node records");
        var seen = new HashSet<List<?>>();
        var normalized = new java.util.ArrayList<Map<String, Object>>();
        for (Object row : rows) {
            if (!(row instanceof Map<?, ?> n) || !n.keySet().equals(Set.of("ip", "port", "enabled", "note")))
                throw new IllegalArgumentException("Invalid peer node fields");
            if (!(n.get("port") instanceof Integer port) || port < 1 || port > 65535)
                throw new IllegalArgumentException("Peer port must be 1..65535");
            if (!(n.get("enabled") instanceof Boolean)) throw new IllegalArgumentException("Peer enabled must be a boolean");
            if (!(n.get("note") instanceof String note) || note.codePointCount(0, note.length()) > 240)
                throw new IllegalArgumentException("Peer note must be a string of at most 240 characters");
            String ip = org.freequantdb.infrastructure.network.IpAddress.canonical(n.get("ip"));
            if (!seen.add(List.of(ip, port))) throw new IllegalArgumentException("Duplicate peer node");
            normalized.add(Map.of("ip", ip, "port", port, "note", note, "enabled", n.get("enabled")));
        }
        return normalized;
    }
}
