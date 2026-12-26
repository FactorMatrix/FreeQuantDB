package org.freequantdb.infrastructure.torrent;

import org.freequantdb.infrastructure.network.PeerPolicy;
import org.freequantdb.common.SdkOperation;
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
public class TorrentSessions {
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

    @SdkOperation("bt.session.open")
    public Object btSessionOpen(Map<String, Object> args) {
        try {
            return open(args);
        } catch (IOException error) {
            throw storageFailure(error);
        }
    }

    @SdkOperation("bt.session.close")
    public Object btSessionClose(Map<String, Object> args) {
        close(string(args, "session"));
        return null;
    }

    @SdkOperation("bt.session.add")
    public Object btSessionAdd(Map<String, Object> args) {
        return use(args, runtime -> {
            runtime.add(string(args, "identity"), path(args, "torrent"), path(args, "save"),
                                enabled(args, "recheck"), enabled(args, "upload"), optionalString(args, "magnet"),
                                optionalString(args, "scope"));
            return null;
        });
    }

    @SdkOperation("bt.session.add_magnet")
    public Object sessionAddMagnet(Map<String, Object> args) {
        return use(args, runtime -> {
            runtime.addMagnet(string(args, "identity"), string(args, "magnet"),
                                path(args, "save"), optionalString(args, "scope"));
            return null;
        });
    }

    @SdkOperation("bt.session.accept_metadata")
    public Object sessionAcceptMetadata(Map<String, Object> args) {
        return use(args, runtime -> {
            var item = manifest(args);
            boolean ready = runtime.acceptMetadata(item);
            return Map.of("accepted", ready, "audit", runtime.metadataAudit(item.identity()));
        });
    }

    @SdkOperation("bt.session.poll")
    public Object btSessionPoll(Map<String, Object> args) {
        return use(args, runtime -> {
            boolean downloads = !Boolean.FALSE.equals(args.get("include_downloads"));
            return enabled(args, "collected") ? runtime.collectChanges(downloads) : runtime.pollSnapshot(downloads);
        });
    }

    @SdkOperation("bt.session.snapshot")
    public Object btSessionSnapshot(Map<String, Object> args) {
        return use(args, runtime -> {
            return runtime.snapshot(enabled(args, "status"));
        });
    }

    @SdkOperation("bt.session.remove")
    public Object btSessionRemove(Map<String, Object> args) {
        return use(args, runtime -> {
            runtime.remove(string(args, "identity"), enabled(args, "forget_resume")
                    ? TorrentSession.ResumeMode.DISCARD : TorrentSession.ResumeMode.SAVE);
            return null;
        });
    }

    @SdkOperation("bt.session.flush")
    public Object btSessionFlush(Map<String, Object> args) {
        return use(args, runtime -> {
            return runtime.flushed(string(args, "identity"));
        });
    }

    @SdkOperation("bt.session.promote")
    public Object btSessionPromote(Map<String, Object> args) {
        return use(args, runtime -> {
            runtime.promote(string(args, "identity"), path(args, "source"), path(args, "destination"));
            return null;
        });
    }

    @SdkOperation("bt.session.connect")
    public Object btSessionConnect(Map<String, Object> args) {
        return use(args, runtime -> {
            runtime.connect(peers(args.get("peers")));
            return null;
        });
    }

    @SdkOperation("bt.session.connect_peer")
    public Object sessionConnectPeer(Map<String, Object> args) {
        return use(args, runtime -> {
            runtime.connectPeer(string(args, "identity"), endpoint(args.get("peer")));
            return null;
        });
    }

    @SdkOperation("bt.session.save_resume")
    public Object sessionSaveResume(Map<String, Object> args) {
        return use(args, runtime -> {
            runtime.saveResume(enabled(args, "modified"));
            return null;
        });
    }

    @SdkOperation("bt.session.metadata")
    public Object btSessionMetadata(Map<String, Object> args) {
        return use(args, runtime -> {
            return Base64.getEncoder().encodeToString(runtime.metadata(string(args, "identity")));
        });
    }

    @SdkOperation("bt.session.status")
    public Object btSessionStatus(Map<String, Object> args) {
        return use(args, runtime -> {
            return runtime.status(string(args, "identity"));
        });
    }

    @SdkOperation("bt.session.statuses")
    public Object btSessionStatuses(Map<String, Object> args) {
        return use(args, runtime -> {
            return runtime.statuses(args.get("identities") instanceof List<?> identities ? identities : null);
        });
    }

    @SdkOperation("bt.session.transfers")
    public Object btSessionTransfers(Map<String, Object> args) {
        return transfers(string(args, "session"));
    }

    @SdkOperation("bt.session.stats")
    public Object btSessionStats(Map<String, Object> args) {
        return use(args, runtime -> {
            return runtime.stats();
        });
    }

    @SdkOperation("bt.session.seed_port")
    public Object sessionSeedPort(Map<String, Object> args) {
        return use(args, runtime -> {
            return runtime.seedingPort();
        });
    }

    @SdkOperation("bt.session.listener")
    public Object btSessionListener(Map<String, Object> args) {
        return listener(string(args, "session"));
    }

    @SdkOperation("bt.session.await_listener")
    public Object sessionAwaitListener(Map<String, Object> args) {
        return use(args, runtime -> {
            return runtime.awaitListener(number(args,"port"));
        });
    }

    @SdkOperation("bt.session.validate_completed")
    public Object sessionValidateCompleted(Map<String, Object> args) {
        return use(args, runtime -> {
            return runtime.validateCompleted(manifest(args));
        });
    }

    @SdkOperation("bt.session.capabilities")
    public Object btSessionCapabilities(Map<String, Object> args) {
        return Map.of("peer_classes", TorrentPeerClasses.available());
    }

    @SdkOperation("bt.session.settings")
    public Object btSessionSettings(Map<String, Object> args) {
        return use(args, runtime -> {
            return runtime.settings();
        });
    }

    @SdkOperation("bt.session.upload_policy")
    public Object sessionUploadPolicy(Map<String, Object> args) {
        return use(args, runtime -> {
            return runtime.uploadPolicy(args.containsKey("seed_limit") ? number(args,"seed_limit") : null);
        });
    }

    @SdkOperation("bt.session.apply")
    public Object btSessionApply(Map<String, Object> args) {
        return use(args, runtime -> {
            runtime.apply(settings(args.get("settings")),
                                args.get("discovery") instanceof Boolean discovery ? discovery : null);
            return null;
        });
    }

    @SdkOperation("bt.session.add_dht_node")
    public Object sessionAddDhtNode(Map<String, Object> args) {
        return use(args, runtime -> {
            runtime.addDhtNode(endpoint(args.get("peer")));
            return null;
        });
    }

    @SdkOperation("bt.session.priority_set")
    public Object sessionPrioritySet(Map<String, Object> args) {
        return use(args, runtime -> {
            return runtime.configurePriority(peerPolicy, priorityRules(args));
        });
    }

    @SdkOperation("bt.session.priority_view")
    public Object sessionPriorityView(Map<String, Object> args) {
        return use(args, runtime -> {
            return runtime.priorityStatus();
        });
    }

    public void close(String id) {
        withSession(id, session -> {
            if (sessions.remove(id, session)) session.close();
            return null;
        });
    }

    public Map<String,Object> listener(String id) {
        return withSession(id, TorrentSession::listener);
    }

    public List<Map<String,Object>> transfers(String id) {
        return withSession(id, TorrentSession::transferStatus);
    }

    /** Lock-free summary read from the latest poll snapshot; avoids contending with the session lock. */
    public Map<String,Object> runtimeSummary(String id) {
        var session = sessions.get(id);
        if (session == null) throw new IllegalArgumentException("Unknown BitTorrent session");
        return session.runtimeSummarySnapshot().toMap();
    }

    public Map<String,Object> uploadPeers(String id) {
        return withSession(id, TorrentSession::uploadPeers);
    }

    public Map<String,Object> scanSupplyPeers(String id, List<String> scopes) {
        return withSession(id, session -> session.scanSupplyPeers(scopes));
    }

    public Map<String,Object> uploadPolicy(String id, int seedLimit) {
        return withSession(id, session -> session.uploadPolicy(seedLimit));
    }

    public Map<String,Object> poll(String id, boolean downloads) {
        return withSession(id, session -> session.pollSnapshot(downloads));
    }

    @FunctionalInterface
    private interface StorageOperation {
        Object run(TorrentSession session) throws IOException;
    }

    private static IllegalArgumentException storageFailure(IOException error) {
        return new IllegalArgumentException("BitTorrent storage operation failed: " + error.getMessage(), error);
    }

    private Object use(Map<String,Object> args, StorageOperation operation) {
        return withSession(string(args, "session"), session -> {
            try {
                return operation.run(session);
            } catch (IOException error) {
                throw storageFailure(error);
            }
        });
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
