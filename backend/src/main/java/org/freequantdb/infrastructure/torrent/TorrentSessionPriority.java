package org.freequantdb.infrastructure.torrent;

import org.freequantdb.infrastructure.network.PeerPolicy;

import com.frostwire.jlibtorrent.Address;
import com.frostwire.jlibtorrent.Sha1Hash;
import com.frostwire.jlibtorrent.TcpEndpoint;
import com.frostwire.jlibtorrent.TorrentHandle;
import com.frostwire.jlibtorrent.swig.ip_filter;
import com.frostwire.jlibtorrent.swig.peer_info;
import com.frostwire.jlibtorrent.swig.peer_info_vector;
import com.frostwire.jlibtorrent.swig.session_handle;
import com.frostwire.jlibtorrent.swig.settings_pack;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

final class TorrentSessionPriority implements AutoCloseable {
    private static final String NORMAL = "normal";
    private static final String HIGH = "high";
    private static final String NOTE = "Relative native scheduling only under rate limiting; no guaranteed speed or ratio. IP is not identity.";
    private static final int HANDSHAKE = peer_info.handshake.or_(peer_info.connecting).to_int();

    private record Key(String identity, String ip, int port, String local, String peerId) {}
    private record Connection(Key key, int rate, long uploaded) {}
    private final PeerPolicy policy;
    private final session_handle session;
    private final TorrentPeerClasses nativeClasses;
    private final Supplier<Map<String, TorrentHandle>> handles;
    private final int highClass;
    private final int normalClass;
    private final Map<Key, String> assignments = new LinkedHashMap<>();
    private Map<String, String> levels = Map.of();
    private List<Map<String, Object>> rules = List.of();
    private ip_filter filter;

    TorrentSessionPriority(PeerPolicy policy, session_handle session, Supplier<Map<String, TorrentHandle>> handles) {
        this.policy = policy;
        this.session = session;
        this.handles = handles;
        nativeClasses = new TorrentPeerClasses(session);
        normalClass = nativeClasses.global();
        highClass = nativeClasses.create("fqdb-high-upload");
        if (highClass < 0 || highClass >= Integer.SIZE) {
            nativeClasses.delete(highClass);
            throw new IllegalStateException("No native peer-class slots are available");
        }
        nativeClasses.configureHighPriority(highClass);
    }

    @SuppressWarnings("unchecked")
    Map<String, Object> apply(List<?> requested) {
        var rules = (List<Map<String, Object>>) policy.handle("peers.priority_rules", Map.of("rules", requested));
        var previous = levels;
        var updated = (Map<String, String>) policy.handle("peers.priority_levels", Map.of("rules", rules));
        for (var peer : connections()) assignments.putIfAbsent(peer.key(), previous.getOrDefault(peer.key().ip(), NORMAL));

        var mapping = new ip_filter();
        try {
            long globalMask = 1L << normalClass;
            mapping.add_rule(new Address("0.0.0.0").swig(), new Address("255.255.255.255").swig(), globalMask);
            mapping.add_rule(new Address("::").swig(), new Address("ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff").swig(), globalMask);
            for (var entry : updated.entrySet()) {
                if (!HIGH.equals(entry.getValue())) continue;
                var address = new Address(entry.getKey());
                mapping.add_rule(address.swig(), address.swig(), globalMask | (1L << highClass));
            }
            session.set_peer_class_filter(mapping);
        } catch (RuntimeException error) {
            mapping.delete();
            throw error;
        }
        if (filter != null) filter.delete();
        filter = mapping;
        this.rules = rules;
        levels = updated;

        // Native filters classify only new connections. Observe both sides of the
        // settings barrier and keep the recorded class of already connected peers.
        session.get_settings().delete();
        var current = connections();
        for (var peer : current) assignments.putIfAbsent(peer.key(), previous.getOrDefault(peer.key().ip(), NORMAL));
        return view(current);
    }

    Map<String, Object> view() { return view(connections()); }

    @SuppressWarnings("unchecked")
    private Map<String, Object> view(List<Connection> peers) {
        var observed = new ArrayList<Map<String, Object>>();
        var live = new LinkedHashMap<Key, String>();
        for (var row : peers) {
            var key = row.key();
            String assigned = assignments.getOrDefault(key, levels.getOrDefault(key.ip(), NORMAL));
            live.put(key, assigned);
            observed.add(Map.of("ip", key.ip(), "endpoint", List.of(key.ip(), key.port()),
                    "assigned_level", assigned, "upload_rate", row.rate(), "uploaded", row.uploaded()));
        }
        assignments.clear();
        assignments.putAll(live);

        int uploadLimit;
        var settings = session.get_settings();
        try { uploadLimit = settings.get_int(settings_pack.int_types.upload_rate_limit.swigValue()); }
        finally { settings.delete(); }
        int normalPriority = nativeClasses.uploadPriority(normalClass);
        int highPriority = nativeClasses.uploadPriority(highClass);
        var displayedRules = new ArrayList<Map<String, Object>>();
        for (var rule : rules) {
            var row = new LinkedHashMap<>(rule);
            boolean high = HIGH.equals(rule.get("level"));
            row.put("local_exception", false);
            row.put("class_id", high ? highClass : normalClass);
            row.put("class_mask", filter.access(new Address((String) rule.get("ip")).swig()));
            row.put("native_upload_priority", high ? highPriority : normalPriority);
            displayedRules.add(row);
        }
        var result = new LinkedHashMap<>((Map<String, Object>) policy.handle("peers.priority_view", Map.of(
                "active", true, "rules", displayedRules, "connections", observed, "global_upload_limit", uploadLimit)));
        result.put("high_class_id", highClass);
        result.put("high_upload_priority", highPriority);
        result.put("normal_upload_priority", normalPriority);
        result.put("note", NOTE);
        return result;
    }

    private List<Connection> connections() {
        var result = new ArrayList<Connection>();
        var peers = new peer_info_vector();
        try {
            handles.get().forEach((identity, handle) -> {
                if (!handle.isValid()) return;
                peers.clear();
                handle.swig().get_peer_info(peers);
                for (var peer : peers) {
                    if ((peer.getFlags().to_int() & HANDSHAKE) != 0) continue;
                    var remote = new TcpEndpoint(peer.remote_endpoint());
                    String ip = remote.address().toString();
                    if (ip.startsWith("::ffff:") && ip.lastIndexOf('.') >= 0) ip = ip.substring(7);
                    var key = new Key(identity, ip, remote.port(), new TcpEndpoint(peer.local_endpoint()).toString(),
                            new Sha1Hash(peer.getPid()).toHex());
                    result.add(new Connection(key, peer.getPayload_up_speed(), peer.getTotal_upload()));
                }
            });
        } finally {
            peers.delete();
        }
        return result;
    }

    @Override public void close() {
        if (filter != null) filter.delete();
        // Remove the session filter reference before releasing the class itself.
        var base = new ip_filter();
        try {
            long globalMask = 1L << normalClass;
            base.add_rule(new Address("0.0.0.0").swig(), new Address("255.255.255.255").swig(), globalMask);
            base.add_rule(new Address("::").swig(), new Address("ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff").swig(), globalMask);
            session.set_peer_class_filter(base);
        } finally {
            base.delete();
            nativeClasses.delete(highClass);
        }
    }
}
