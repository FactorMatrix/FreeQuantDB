package org.freequantdb.infrastructure.torrent;

import com.frostwire.jlibtorrent.alerts.SessionStatsAlert;
import com.frostwire.jlibtorrent.swig.libtorrent;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/** Collect native libtorrent session_stats counters and OS socket diagnostics on demand. */
final class SessionStats {
    private static final Map<String, Integer> METRICS = resolve(
            "dht.dht_nodes",
            "dht.dht_messages_in",
            "dht.dht_messages_out",
            "dht.dht_messages_out_dropped",
            "dht.dht_bytes_in",
            "dht.dht_bytes_out",
            "dht.dht_get_peers_out",
            "dht.dht_announce_peer_out",
            "net.sent_bytes",
            "net.recv_bytes",
            "net.sent_payload_bytes",
            "net.recv_payload_bytes",
            "net.sent_tracker_bytes",
            "net.has_incoming_connections",
            "ses.num_seeding_torrents",
            "ses.num_queued_seeding_torrents",
            "ses.num_downloading_torrents",
            "ses.num_queued_download_torrents",
            "utp.utp_packets_in",
            "utp.utp_packets_out",
            "tracker.num_queued_tracker_announces"
    );

    private final Map<String, Long> latest = new LinkedHashMap<>();

    private static Map<String, Integer> resolve(String... names) {
        var resolved = new LinkedHashMap<String, Integer>();
        for (String name : names) {
            int idx = libtorrent.find_metric_idx_s(name);
            if (idx >= 0) resolved.put(name, idx);
        }
        return Map.copyOf(resolved);
    }

    synchronized void record(SessionStatsAlert alert) {
        METRICS.forEach((name, idx) -> latest.put(name, alert.value(idx)));
    }

    synchronized long metric(String name) {
        return latest.getOrDefault(name, 0L);
    }

    synchronized Map<String, Object> snapshot(int torrentsTotal, int hotTorrents, double dhtBudgetTokens) {
        return snapshot(torrentsTotal, hotTorrents, dhtBudgetTokens, Map.of());
    }

    synchronized Map<String, Object> snapshot(int torrentsTotal, int hotTorrents, double dhtBudgetTokens,
                                            Map<String, Object> extras) {
        var out = new LinkedHashMap<String, Object>();
        out.put("torrents_total", torrentsTotal);
        out.put("hot_torrents", hotTorrents);
        out.put("dht_budget_tokens", dhtBudgetTokens);
        if (extras != null) out.putAll(extras);
        out.put("metrics", new LinkedHashMap<>(latest));
        out.putAll(processSockets());
        return out;
    }

    private static Map<String, Object> processSockets() {
        var sockets = new LinkedHashMap<String, Object>();
        if (!System.getProperty("os.name", "").toLowerCase().contains("linux")) return sockets;
        sockets.put("proc_udp", countLines(Path.of("/proc/net/udp")));
        sockets.put("proc_udp6", countLines(Path.of("/proc/net/udp6")));
        long fdSockets = 0;
        try (var dir = Files.newDirectoryStream(Path.of("/proc/self/fd"))) {
            for (Path entry : dir) {
                try {
                    if (Files.readSymbolicLink(entry).toString().startsWith("socket:")) fdSockets++;
                } catch (IOException ignored) { }
            }
        } catch (IOException ignored) {
            fdSockets = -1;
        }
        sockets.put("fd_sockets", fdSockets);
        return sockets;
    }

    private static long countLines(Path procFile) {
        try (var lines = Files.lines(procFile)) {
            return Math.max(0, lines.count() - 1);
        } catch (IOException ignored) {
            return -1;
        }
    }
}
