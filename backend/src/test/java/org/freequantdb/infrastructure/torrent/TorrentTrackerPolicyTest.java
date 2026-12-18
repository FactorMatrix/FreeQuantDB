package org.freequantdb.infrastructure.torrent;

import com.frostwire.jlibtorrent.AddTorrentParams;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TorrentTrackerPolicyTest {
    @Test
    void bareMagnetGetsNativeDiscoveryWithoutChangingItsIdentity() {
        var magnet = AddTorrentParams.parseMagnetUri("magnet:?xt=urn:btih:" + "a".repeat(40));
        var identity = magnet.getInfoHashes().getV1().toHex();
        var plain = TorrentSession.discoverTrackers(null, magnet, null, true, false);
        assertEquals(TorrentSession.PUBLIC_TRACKERS, new ArrayList<>(plain.keySet()));
        var combined = TorrentSession.discoverTrackers(null, magnet, null, true, true);
        var expected = new ArrayList<>(TorrentSession.PUBLIC_TRACKERS);
        expected.addAll(TorrentSession.WEBTORRENT_TRACKERS);
        assertEquals(expected, new ArrayList<>(combined.keySet()));
        assertEquals(identity, magnet.getInfoHashes().getV1().toHex());
        assertTrue(magnet.trackers().isEmpty());
        assertTrue(TorrentSession.discoverTrackers(null, magnet, null, false, true).isEmpty());
    }

    @Test
    void cachedTrackersKeepTierOrderAndExplicitTrackersTakePrecedence() {
        var current = new AddTorrentParams();
        current.trackers(TorrentSession.PUBLIC_TRACKERS);
        current.trackerTiers(List.of(2, 4));
        var combined = TorrentSession.discoverTrackers(null, current, null, true, true);
        assertEquals(List.of(2, 4, 5, 6, 7), new ArrayList<>(combined.values()));
        for (String choice : List.of(TorrentSession.PUBLIC_TRACKERS.get(0), TorrentSession.WEBTORRENT_TRACKERS.get(0),
                "http://127.0.0.1:9091/announce")) {
            var declared = new AddTorrentParams();
            declared.trackers(List.of(choice));
            assertEquals(Map.of(choice, 0), TorrentSession.discoverTrackers(null, current, declared, true, true));
        }
    }
}
