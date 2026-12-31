package org.freequantdb.infrastructure.torrent;

import com.frostwire.jlibtorrent.AddTorrentParams;
import com.frostwire.jlibtorrent.Address;
import com.frostwire.jlibtorrent.TcpEndpoint;
import com.frostwire.jlibtorrent.TorrentHandle;
import com.frostwire.jlibtorrent.TorrentInfo;
import com.frostwire.jlibtorrent.swig.ip_filter;
import com.frostwire.jlibtorrent.swig.peer_info;
import com.frostwire.jlibtorrent.swig.peer_info_vector;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import org.freequantdb.infrastructure.metainfo.MagnetParser;

/**
 * Cohesive helper for BitTorrent peer inspection, magnet parsing, tracker discovery, and IP
 * filtering extracted out of {@link TorrentSession}.
 */
final class TorrentPeerInspector {
    private static final int PEER_HANDSHAKE = peer_info.handshake.or_(peer_info.connecting).to_int();

    private TorrentPeerInspector() {}

    record PeerRow(
            String ip,
            int port,
            String endpoint,
            int uploadRate,
            int downloadRate,
            long uploaded,
            long downloaded,
            float progress,
            String identity,
            String scope,
            String name) {
        Map<String, Object> toMap() {
            var item = new LinkedHashMap<String, Object>();
            item.put("ip", ip);
            item.put("port", port);
            item.put("endpoint", endpoint);
            item.put("upload_rate", uploadRate);
            item.put("download_rate", downloadRate);
            item.put("uploaded", uploaded);
            item.put("downloaded", downloaded);
            item.put("progress", progress);
            item.put("identity", identity);
            item.put("scope", scope);
            item.put("name", name);
            item.put("endpoint_kind", "transport_endpoint");
            item.put("remote_machine_identity", null);
            return item;
        }
    }

    record PeerTarget(String identity, TorrentHandle handle, boolean upload, String scope, String name) {}

    static Map<String, Object> inspectConnectedPeers(List<PeerTarget> targets) {
        var uploadRows = new ArrayList<PeerRow>();
        var downloadRows = new ArrayList<PeerRow>();
        var uploadEndpointIps = new LinkedHashSet<String>();
        var downloadEndpointIps = new LinkedHashSet<String>();
        long totalUploadRate = 0;
        long totalDownloadRate = 0;
        var peers = new peer_info_vector();
        try {
            for (var target : targets) {
                if (!target.handle().isValid()) continue;
                peers.clear();
                target.handle().swig().get_peer_info(peers);
                for (var peer : peers) {
                    if ((peer.getFlags().to_int() & PEER_HANDSHAKE) != 0) continue;
                    int upRate = Math.max(0, peer.getPayload_up_speed());
                    int downRate = Math.max(0, peer.getPayload_down_speed());
                    long uploaded = Math.max(0L, peer.getTotal_upload());
                    long downloaded = Math.max(0L, peer.getTotal_download());
                    var remote = new TcpEndpoint(peer.remote_endpoint());
                    String ip = remote.address().toString();
                    if (ip.startsWith("::ffff:") && ip.lastIndexOf('.') >= 0) ip = ip.substring(7);
                    String endpoint = ip + ":" + remote.port();
                    var row = new PeerRow(
                            ip, remote.port(), endpoint, upRate, downRate, uploaded, downloaded,
                            peer.getProgress(), target.identity(),
                            target.scope() != null ? target.scope() : "",
                            target.name() != null ? target.name() : "");

                    if (target.upload() || upRate > 0 || uploaded > 0) {
                        uploadEndpointIps.add(ip);
                        totalUploadRate += upRate;
                        uploadRows.add(row);
                    }
                    if (!target.upload() || downRate > 0 || downloaded > 0) {
                        downloadEndpointIps.add(ip);
                        totalDownloadRate += downRate;
                        downloadRows.add(row);
                    }
                }
            }
        } finally {
            peers.delete();
        }
        uploadRows.sort(Comparator.comparingInt(PeerRow::uploadRate).reversed()
                .thenComparing(Comparator.comparingLong(PeerRow::uploaded).reversed())
                .thenComparing(PeerRow::endpoint));
        downloadRows.sort(Comparator.comparingInt(PeerRow::downloadRate).reversed()
                .thenComparing(Comparator.comparingLong(PeerRow::downloaded).reversed())
                .thenComparing(PeerRow::endpoint));
        var result = new LinkedHashMap<String, Object>();
        result.put("peers", uploadRows.stream().map(PeerRow::toMap).toList());
        result.put("machine_count", uploadRows.isEmpty() ? 0 : null);
        result.put("machine_count_known", uploadRows.isEmpty());
        result.put("distinct_endpoint_ip_count", uploadEndpointIps.size());
        result.put("connection_count", uploadRows.size());
        result.put("total_upload_rate", totalUploadRate);
        result.put("download_peers", downloadRows.stream().map(PeerRow::toMap).toList());
        result.put("download_machine_count", downloadRows.isEmpty() ? 0 : null);
        result.put("download_machine_count_known", downloadRows.isEmpty());
        result.put("download_distinct_endpoint_ip_count", downloadEndpointIps.size());
        result.put("download_connection_count", downloadRows.size());
        result.put("total_download_rate", totalDownloadRate);
        return result;
    }

    static void addFilterRule(ip_filter filter, String first, String last, long mask) {
        filter.add_rule(new Address(first).swig(), new Address(last).swig(), mask);
    }

    static AddTorrentParams parseMagnet(String identity, String magnet) {
        var parsed = MagnetParser.parse(magnet);
        if (!identity.equals(parsed.identity()))
            throw new IllegalArgumentException("Magnet info-hash does not match trusted manifest");
        return AddTorrentParams.parseMagnetUri(parsed.normalized());
    }

    static Map<String, Integer> discoverTrackers(
            TorrentInfo info,
            AddTorrentParams current,
            AddTorrentParams declared,
            boolean discovery,
            boolean webtorrent,
            List<String> publicTrackers,
            List<String> webtorrentTrackers) {
        var trackers = new LinkedHashMap<String, Integer>();
        if (info != null) info.trackers().forEach(tracker -> trackers.put(tracker.url(), tracker.tier()));
        boolean privateTorrent = info != null && info.isPrivate();
        if (privateTorrent || declared != null && !declared.trackers().isEmpty()) {
            if (declared != null) addTrackers(trackers, declared, false);
        } else {
            addTrackers(trackers, current, true);
        }
        if (privateTorrent || !discovery) return trackers;

        List<String> defaults = new ArrayList<>(publicTrackers);
        if (webtorrent) defaults.addAll(webtorrentTrackers);
        if (trackers.isEmpty() || trackers.keySet().containsAll(publicTrackers) && defaults.containsAll(trackers.keySet())) {
            int tier = trackers.values().stream().max(Integer::compareTo).orElse(-1) + 1;
            for (String tracker : defaults) {
                if (!trackers.containsKey(tracker)) trackers.put(tracker, tier++);
            }
        }
        return trackers;
    }

    private static void addTrackers(Map<String, Integer> trackers, AddTorrentParams source, boolean override) {
        var urls = source.trackers();
        var tiers = source.trackerTiers();
        for (int index = 0; index < urls.size(); index++) {
            int tier = index < tiers.size() ? tiers.get(index) : 0;
            if (override) trackers.put(urls.get(index), tier);
            else trackers.putIfAbsent(urls.get(index), tier);
        }
    }
}
