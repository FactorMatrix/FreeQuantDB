package org.freequantdb.infrastructure.torrent;

import com.frostwire.jlibtorrent.TorrentStatus;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Immutable status snapshot projections for active BitTorrent handles and session-level summaries,
 * kept independent of {@link TorrentSession}'s native lifecycle and locking code.
 */
final class TorrentStatusView {
    private TorrentStatusView() {}

    record RuntimeSummary(
            long downloadRate,
            long uploadRate,
            int peerConnections,
            boolean listening,
            int listenPort,
            String uploadLimitMode,
            int effectiveUploadLimit) {
        Map<String, Object> toMap() {
            var out = new LinkedHashMap<String, Object>();
            out.put("download_rate", downloadRate);
            out.put("upload_rate", uploadRate);
            out.put("peer_connections", peerConnections);
            out.put("listening", listening);
            out.put("listen_port", listenPort);
            out.put("upload_limit_mode", uploadLimitMode);
            out.put("effective_upload_limit", effectiveUploadLimit);
            return out;
        }
    }

    record CachedStatus(
            boolean hasMetadata,
            boolean isSeeding,
            int numPeers,
            float progress,
            long totalWanted,
            long allTimeUpload,
            long allTimeDownload,
            long totalPayloadUpload,
            long totalPayloadDownload,
            TorrentStatus.State state,
            String savePath,
            int uploadRate,
            int downloadRate,
            int downloadPayloadRate,
            boolean needSaveResume) {
        static CachedStatus from(TorrentStatus status) {
            return new CachedStatus(
                    status.hasMetadata(), status.isSeeding(), status.numPeers(), status.progress(),
                    status.totalWanted(), status.allTimeUpload(), status.allTimeDownload(),
                    status.totalPayloadUpload(), status.totalPayloadDownload(),
                    status.state(), status.swig().getSave_path(),
                    status.uploadRate(), status.downloadRate(), status.downloadPayloadRate(),
                    status.needSaveResume());
        }

        Map<String, Object> statusView() {
            return Map.ofEntries(
                    Map.entry("has_metadata", hasMetadata), Map.entry("is_seeding", isSeeding),
                    Map.entry("num_peers", numPeers), Map.entry("progress", progress),
                    Map.entry("total_wanted", totalWanted), Map.entry("all_time_upload", allTimeUpload),
                    Map.entry("all_time_download", allTimeDownload),
                    Map.entry("total_payload_upload", totalPayloadUpload),
                    Map.entry("total_payload_download", totalPayloadDownload),
                    Map.entry("state", state.name()), Map.entry("save_path", savePath),
                    Map.entry("upload_rate", uploadRate), Map.entry("download_rate", downloadRate),
                    Map.entry("download_payload_rate", downloadPayloadRate));
        }

        Map<String, Object> transferView(String id) {
            return Map.of(
                    "id", id,
                    "seeding", isSeeding,
                    "progress", progress,
                    "peers", numPeers,
                    "upload_rate", uploadRate,
                    "download_rate", downloadRate,
                    "uploaded", Math.max(allTimeUpload, totalPayloadUpload));
        }
    }
}
