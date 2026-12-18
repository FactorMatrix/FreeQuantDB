package org.freequantdb.infrastructure.torrent;

import org.freequantdb.infrastructure.network.PeerPolicy;
import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.download.service.TorrentPolicy;

import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

@Service
public class TorrentSessions implements ManagementDomain {
    private final TorrentPolicy policy;
    private final PeerPolicy peerPolicy;
    private final Map<String, TorrentSession> sessions = new ConcurrentHashMap<>();

    public TorrentSessions(TorrentPolicy policy, PeerPolicy peerPolicy) {
        this.policy = policy;
        this.peerPolicy = peerPolicy;
    }

    public record SeedFile(String name, Long size, String magnet, String scope) {
        public SeedFile(String name, Long size, String magnet) { this(name, size, magnet, null); }
    }

    public Map<String, Object> reconcileSeeds(String id, Path root, Map<String, SeedFile> candidates, List<String> order,
                                              Set<String> verifying, Set<String> blocked, boolean automatic) {
        return withSession(id, session -> {
            if (!session.rootedAt(root)) throw new IllegalArgumentException("Unknown BitTorrent session");
            return session.reconcileSeeds(candidates, order, verifying, blocked, automatic);
        });
    }

    <T> T withSession(String id, Function<TorrentSession, T> operation) {
        var session = sessions.get(id);
        if (session == null) throw new IllegalArgumentException("Unknown BitTorrent session");
        synchronized (session) {
            if (sessions.get(id) != session) throw new IllegalArgumentException("BitTorrent session is closed");
            return operation.apply(session);
        }
    }

    public Map<String, Object> seedStatus(String id, Path root, Set<String> wanted, boolean includeTransfers) {
        return withSession(id, session -> {
            if (!session.rootedAt(root)) throw new IllegalArgumentException("Unknown BitTorrent session");
            return session.seedStatus(wanted, includeTransfers);
        });
    }

    public Integer seedingPort(String sessionId) {
        if (sessionId == null) return null;
        var runtime = sessions.get(sessionId);
        if (runtime == null) return null;
        synchronized (runtime) {
            return sessions.get(sessionId) == runtime ? runtime.seedingPort() : null;
        }
    }

    public Set<String> downloads(Path root, boolean payloadOnly) {
        var result = new HashSet<String>();
        sessions.values().forEach(runtime -> {
            if (runtime.rootedAt(root)) runtime.downloadIdentities(result, payloadOnly);
        });
        return result;
    }

    @Override public Set<String> operations() {
        return Set.of("bt.session.open", "bt.session.close", "bt.session.add", "bt.session.add_magnet",
                "bt.session.accept_metadata", "bt.session.poll", "bt.session.snapshot", "bt.session.remove",
                "bt.session.flush", "bt.session.promote", "bt.session.connect", "bt.session.connect_peer",
                "bt.session.save_resume", "bt.session.metadata", "bt.session.status", "bt.session.statuses",
                "bt.session.transfers", "bt.session.stats", "bt.session.seed_port", "bt.session.listener",
                "bt.session.await_listener", "bt.session.validate_completed", "bt.session.capabilities",
                "bt.session.settings", "bt.session.upload_policy", "bt.session.apply", "bt.session.add_dht_node", "bt.session.priority_set",
                "bt.session.priority_view");
    }

    @Override public Object handle(String operation, Map<String, Object> args) {
        try {
            if (operation.equals("bt.session.open")) return open(args);
            if (operation.equals("bt.session.capabilities"))
                return Map.of("peer_classes", TorrentPeerClasses.available());
            String key = string(args, "session");
            var runtime = sessions.get(key);
            if (runtime == null) throw new IllegalArgumentException("Unknown BitTorrent session");
            synchronized (runtime) {
                if (sessions.get(key) != runtime) throw new IllegalArgumentException("BitTorrent session is closed");
                return invoke(operation, args, key, runtime);
            }
        } catch (IOException error) {
            throw new IllegalArgumentException("BitTorrent storage operation failed: " + error.getMessage(), error);
        }
    }

    private Object invoke(String operation, Map<String, Object> args, String key, TorrentSession runtime) throws IOException {
        switch (operation) {
            case "bt.session.close" -> {
                if (sessions.remove(key, runtime)) runtime.close();
            }
            case "bt.session.add" -> runtime.add(string(args, "identity"), path(args, "torrent"), path(args, "save"),
                    enabled(args, "recheck"), enabled(args, "upload"), optionalString(args, "magnet"),
                    optionalString(args, "scope"));
            case "bt.session.add_magnet" -> runtime.addMagnet(string(args, "identity"), string(args, "magnet"),
                    path(args, "save"), optionalString(args, "scope"));
            case "bt.session.accept_metadata" -> {
                var item = manifest(args);
                boolean ready = runtime.acceptMetadata(item);
                return Map.of("accepted", ready, "audit", runtime.metadataAudit(item.identity()));
            }
            case "bt.session.poll" -> {
                boolean downloads = !Boolean.FALSE.equals(args.get("include_downloads"));
                return enabled(args, "collected") ? runtime.collectChanges(downloads) : runtime.pollSnapshot(downloads);
            }
            case "bt.session.snapshot" -> { return runtime.snapshot(enabled(args, "status")); }
            case "bt.session.listener" -> { return runtime.listener(); }
            case "bt.session.await_listener" -> { return runtime.awaitListener(number(args,"port")); }
            case "bt.session.seed_port" -> { return runtime.seedingPort(); }
            case "bt.session.transfers" -> { return runtime.transferStatus(); }
            case "bt.session.stats" -> { return runtime.stats(); }
            case "bt.session.remove" -> runtime.remove(string(args, "identity"), !enabled(args, "forget_resume"));
            case "bt.session.flush" -> { return runtime.flushed(string(args, "identity")); }
            case "bt.session.promote" -> runtime.promote(string(args, "identity"), path(args, "source"), path(args, "destination"));
            case "bt.session.connect" -> runtime.connect(peers(args.get("peers")));
            case "bt.session.connect_peer" -> runtime.connectPeer(string(args, "identity"), endpoint(args.get("peer")));
            case "bt.session.save_resume" -> runtime.saveResume(enabled(args, "modified"));
            case "bt.session.metadata" -> { return Base64.getEncoder().encodeToString(runtime.metadata(string(args, "identity"))); }
            case "bt.session.status" -> { return runtime.status(string(args, "identity")); }
            case "bt.session.statuses" -> {
                return runtime.statuses(args.get("identities") instanceof List<?> identities ? identities : null);
            }
            case "bt.session.validate_completed" -> { return runtime.validateCompleted(manifest(args)); }
            case "bt.session.upload_policy" -> {
                return runtime.uploadPolicy(args.containsKey("seed_limit") ? number(args,"seed_limit") : null);
            }
            case "bt.session.settings" -> { return runtime.settings(); }
            case "bt.session.apply" -> runtime.apply(settings(args.get("settings")),
                    args.get("discovery") instanceof Boolean discovery ? discovery : null);
            case "bt.session.add_dht_node" -> runtime.addDhtNode(endpoint(args.get("peer")));
            case "bt.session.priority_set" -> {
                return runtime.configurePriority(peerPolicy, priorityRules(args));
            }
            case "bt.session.priority_view" -> { return runtime.priorityStatus(); }
            default -> throw new IllegalArgumentException("Unknown BitTorrent session operation");
        }
        return null;
    }

    private String open(Map<String, Object> args) throws IOException {
        if (!TorrentPeerClasses.available())
            throw new IllegalArgumentException("This jlibtorrent build does not expose native peer-class scheduling");
        boolean discovery = enabled(args, "discovery");
        String overlay = optionalString(args, "overlay");
        NetworkProfile profile = overlay != null ? NetworkProfile.OVERLAY
                : NetworkProfile.parse(optionalString(args, "network_profile"));
        var overrides = args.containsKey("settings") && args.get("settings") != null ? settings(args.get("settings")) : null;
        var settings = TorrentSessionSettings.startup(string(args, "listen"), discovery, overlay,
                args.get("bootstrap") instanceof String bootstrap ? bootstrap : TorrentSessionSettings.DHT_BOOTSTRAP,
                number(args, "upload_limit"), number(args, "download_limit"), number(args, "connections_limit"),
                profile, overrides);
        int hotSetSize = args.get("hot_set_size") instanceof Number size
                ? Math.max(0, size.intValue()) : profile.defaultHotSetSize();
        boolean legacyRotation = enabled(args, "legacy_rotation");
        double probeSeconds = args.get("probe_seconds") instanceof Number p && p.doubleValue() >= 0
                ? p.doubleValue() : profile.probeSeconds();
        var runtime = new TorrentSession(policy, path(args, "root"), discovery, overlay, settings, null,
                hotSetSize, profile, legacyRotation, probeSeconds);
        try {
            runtime.initialLimit(number(args,"upload_limit"));
            runtime.configurePriority(peerPolicy, args.containsKey("priority_rules") ? priorityRules(args) : List.of());
        } catch (RuntimeException error) {
            runtime.close();
            throw new IllegalArgumentException(error.getMessage(), error);
        }
        String id = UUID.randomUUID().toString();
        sessions.put(id, runtime);
        return id;
    }

    private static Path path(Map<String, Object> args, String key) { return Path.of(string(args, key)); }
    private static boolean enabled(Map<String, Object> args, String key) { return Boolean.TRUE.equals(args.get(key)); }

    private static TorrentSession.Manifest manifest(Map<String, Object> args) {
        return new TorrentSession.Manifest(string(args, "identity"), string(args, "name"),
                args.get("size") instanceof Number size ? size.longValue() : null, string(args, "magnet"),
                optionalString(args, "scope"));
    }

    private static int number(Map<?, ?> args, String key) {
        if (!(args.get(key) instanceof Number value) || value.longValue() < 0 || value.longValue() > Integer.MAX_VALUE)
            throw new IllegalArgumentException("Invalid BitTorrent session " + key);
        return value.intValue();
    }

    private static String optionalString(Map<String, Object> args, String key) {
        return args.get(key) == null ? null : string(args, key);
    }

    private static String string(Map<?, ?> args, String key) {
        if (!(args.get(key) instanceof String value) || value.isBlank())
            throw new IllegalArgumentException("Invalid BitTorrent session " + key);
        return value;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> settings(Object input) {
        if (!(input instanceof Map<?, ?> values)) throw new IllegalArgumentException("Invalid BitTorrent session settings");
        return (Map<String, Object>) values;
    }

    private static List<TorrentSession.Endpoint> peers(Object input) {
        if (!(input instanceof List<?> values)) throw new IllegalArgumentException("Invalid BitTorrent peers");
        return values.stream().map(TorrentSessions::endpoint).toList();
    }

    private static List<?> priorityRules(Map<String, Object> args) {
        if (!(args.get("priority_rules") instanceof List<?> rules))
            throw new IllegalArgumentException("Invalid peer-class rules");
        return rules;
    }

    private static TorrentSession.Endpoint endpoint(Object input) {
        if (!(input instanceof Map<?, ?> value)) throw new IllegalArgumentException("Invalid BitTorrent endpoint");
        int port = number(value, "port");
        if (port == 0 || port > 65535) throw new IllegalArgumentException("Invalid BitTorrent endpoint port");
        return new TorrentSession.Endpoint(string(value, "host"), port);
    }

    @PreDestroy void close() {
        for (var entry : sessions.entrySet()) {
            if (sessions.remove(entry.getKey(), entry.getValue())) entry.getValue().close();
        }
    }
}
