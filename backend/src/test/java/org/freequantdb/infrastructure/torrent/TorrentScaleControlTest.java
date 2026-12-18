package org.freequantdb.infrastructure.torrent;

import org.freequantdb.modules.download.service.TorrentPolicy;

import com.frostwire.jlibtorrent.TorrentBuilder;
import com.frostwire.jlibtorrent.TorrentInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

class TorrentScaleControlTest {
    @TempDir Path tempDir;

    @Test
    void dhtBudgetEnforcesBurstAndSteadyStateRate() {
        var budget = new DhtBudget(0.2, 3.0);
        assertTrue(budget.tryAcquire(0.0));
        assertTrue(budget.tryAcquire(0.0));
        assertTrue(budget.tryAcquire(0.0));
        assertFalse(budget.tryAcquire(0.0));
        assertFalse(budget.tryAcquire(4.9));
        assertTrue(budget.tryAcquire(5.0));
        assertFalse(budget.tryAcquire(5.1));
    }

    @Test
    void sessionSettingsAndStatsExposeBoundedDefaults() throws Exception {
        var policy = new TorrentPolicy();
        var settings = TorrentSessionSettings.startup("127.0.0.1:0", false, null, "", 0, 0, 50);
        try (var session = new TorrentSession(policy, Files.createDirectory(tempDir.resolve("stats")),
                false, null, settings, null, 2)) {
            Map<String, Object> view = session.settings();
            assertEquals(60, ((Number) view.get("min_reconnect_time")).intValue());
            assertEquals(8000, ((Number) view.get("dht_upload_rate_limit")).intValue());
            assertEquals(false, view.get("enable_ip_notifier"));
            assertEquals(true, view.get("incoming_starts_queued_torrents"));
            assertEquals(32, ((Number) view.get("active_seeds")).intValue());

            Map<String, Object> stats = session.stats();
            assertEquals(0, stats.get("torrents_total"));
            assertEquals(0, stats.get("hot_torrents"));
            assertInstanceOf(Map.class, stats.get("metrics"));
        }
    }

    @Test
    void silentAutoManagedSeedsCapHotSetAndWakeOnIncomingConnection() throws Exception {
        Path sourceRoot = Files.createDirectory(tempDir.resolve("source"));
        Path recvRoot = Files.createDirectory(tempDir.resolve("recv"));
        var policy = new TorrentPolicy();
        var seedSettings = TorrentSessionSettings.startup("127.0.0.1:0", false, null, "", 0, 0, 50,
                Map.of("active_seeds", 2, "active_limit", 2));
        var recvSettings = TorrentSessionSettings.startup("127.0.0.2:0", false, null, "", 0, 0, 50);

        var random = new Random(7);
        var entries = new ArrayList<TorrentSession.Manifest>();
        var metas = new ArrayList<Path>();
        for (int i = 0; i < 6; i++) {
            byte[] payload = new byte[32_768];
            random.nextBytes(payload);
            Path data = Files.write(sourceRoot.resolve("pkg-" + i + ".parquet"), payload);
            byte[] metaBytes = new TorrentBuilder().path(data.toFile()).flags(TorrentBuilder.V1_ONLY)
                    .pieceSize(16_384).generate().entry().bencode();
            Path meta = Files.write(sourceRoot.resolve("pkg-" + i + ".btmeta"), metaBytes);
            try (var info = new TorrentInfo(metaBytes)) {
                entries.add(new TorrentSession.Manifest(info.infoHashV1().toHex(), data.getFileName().toString(),
                        (long) payload.length, info.makeMagnetUri()));
            }
            metas.add(meta);
        }

        try (var sender = new TorrentSession(policy, sourceRoot, true, null, seedSettings, null, 2);
             var receiver = new TorrentSession(policy, recvRoot, false, null, recvSettings, null, 0)) {
            assertTrue(sender.awaitListener(0));
            assertTrue(receiver.awaitListener(0));
            for (int i = 0; i < entries.size(); i++) {
                var e = entries.get(i);
                sender.add(e.identity(), metas.get(i), sourceRoot, false, true, e.magnet());
            }

            long settleEnd = System.nanoTime() + 5_000_000_000L;
            while (System.nanoTime() < settleEnd) {
                sender.poll();
                var st = sender.stats();
                @SuppressWarnings("unchecked")
                var metrics = (Map<String, Object>) st.get("metrics");
                Number queued = (Number) metrics.get("ses.num_queued_seeding_torrents");
                if (queued != null && queued.longValue() >= 2) break;
                Thread.sleep(50);
            }
            var stats = sender.stats();
            assertEquals(6, stats.get("torrents_total"));
            assertEquals(2, stats.get("hot_torrents"));

            // Download the oldest seed (demoted out of hot set and queued by active_seeds=2).
            var target = entries.get(0);
            byte[] targetMeta = Files.readAllBytes(metas.get(0));
            Path recvMeta = Files.write(recvRoot.resolve("target.btmeta"), targetMeta);
            receiver.add(target.identity(), recvMeta, recvRoot, false, false, target.magnet());
            int seedPort = ((Number) sender.listener().get("listen_port")).intValue();
            receiver.connectPeer(target.identity(), new TorrentSession.Endpoint("127.0.0.1", seedPort));

            long end = System.nanoTime() + 15_000_000_000L;
            while (System.nanoTime() < end) {
                sender.poll();
                receiver.poll();
                if (Boolean.TRUE.equals(receiver.status(target.identity()).get("is_seeding"))) break;
                Thread.sleep(50);
            }
            assertEquals(Boolean.TRUE, receiver.status(target.identity()).get("is_seeding"));
            assertArrayEquals(Files.readAllBytes(sourceRoot.resolve("pkg-0.parquet")),
                    Files.readAllBytes(recvRoot.resolve("pkg-0.parquet")));
        }
    }

    @Test
    void scopeSupplyRendezvousDiscoversSilentSeedsWithoutPerTorrentDht() throws Exception {
        Path seedRoot = Files.createDirectory(tempDir.resolve("rv-seed"));
        Path recvRoot = Files.createDirectory(tempDir.resolve("rv-recv"));
        Path r1Root = Files.createDirectory(tempDir.resolve("rv-r1"));
        Path r2Root = Files.createDirectory(tempDir.resolve("rv-r2"));
        var policy = new TorrentPolicy();
        var dhtOverrides = Map.<String, Object>of(
                "dht_restrict_routing_ips", false,
                "dht_restrict_search_ips", false);
        var seedSettings = TorrentSessionSettings.startup("127.0.0.1:0", true, null, "", 0, 0, 50,
                NetworkProfile.SERVER, dhtOverrides);
        var r1Settings = TorrentSessionSettings.startup("127.0.0.2:0", true, null, "", 0, 0, 50,
                NetworkProfile.SERVER, dhtOverrides);
        var r2Settings = TorrentSessionSettings.startup("127.0.0.3:0", true, null, "", 0, 0, 50,
                NetworkProfile.SERVER, dhtOverrides);
        var recvSettings = TorrentSessionSettings.startup("127.0.0.4:0", true, null, "", 0, 0, 50,
                NetworkProfile.HOME, dhtOverrides);

        byte[] payload = new byte[48_000];
        new Random(11).nextBytes(payload);
        Path data = Files.write(seedRoot.resolve("cn-day.parquet"), payload);
        byte[] metaBytes = new TorrentBuilder().path(data.toFile()).flags(TorrentBuilder.V1_ONLY)
                .pieceSize(16_384).generate().entry().bencode();
        Path meta = Files.write(seedRoot.resolve("cn-day.btmeta"), metaBytes);
        String identity;
        String bareMagnet;
        try (var info = new TorrentInfo(metaBytes)) {
            identity = info.infoHashV1().toHex();
            bareMagnet = "magnet:?xt=urn:btih:" + identity;
        }
        String scope = "cn/stock/base/1d";

        try (var sender = new TorrentSession(policy, seedRoot, true, null, seedSettings, null, 0,
                NetworkProfile.SERVER, false, 0.0);
             var relay1 = new TorrentSession(policy, r1Root, true, null, r1Settings, null, 0,
                NetworkProfile.SERVER, false, 0.0);
             var relay2 = new TorrentSession(policy, r2Root, true, null, r2Settings, null, 0,
                NetworkProfile.SERVER, false, 0.0);
             var receiver = new TorrentSession(policy, recvRoot, true, null, recvSettings, null, 0,
                NetworkProfile.HOME, false, 15.0)) {
            connectDhtMesh(sender, relay1, relay2, receiver);

            sender.add(identity, meta, seedRoot, false, true, bareMagnet, scope);
            receiver.addMagnet(identity, bareMagnet, recvRoot.resolve(identity), scope);

            long end = System.nanoTime() + 15_000_000_000L;
            boolean accepted = false;
            while (System.nanoTime() < end) {
                sender.poll();
                relay1.poll();
                relay2.poll();
                receiver.poll();
                receiver.connect(List.of());
                var st = receiver.status(identity);
                if (!accepted && Boolean.TRUE.equals(st.get("has_metadata"))) {
                    accepted = receiver.acceptMetadata(new TorrentSession.Manifest(
                            identity, "cn-day.parquet", (long) payload.length, bareMagnet, scope));
                }
                if (accepted && Boolean.TRUE.equals(receiver.status(identity).get("is_seeding"))) break;
                Thread.sleep(50);
            }
            assertEquals(0, sender.stats().get("hot_torrents"));
            assertEquals(1, sender.stats().get("scopes_seeded"));
            assertTrue(accepted, "Metadata should be retrieved via scope rendezvous");
            assertEquals(Boolean.TRUE, receiver.status(identity).get("is_seeding"));
            assertArrayEquals(payload, Files.readAllBytes(recvRoot.resolve(identity).resolve("cn-day.parquet")));
        }
    }

    @Test
    void natSeederDiscoversDemandAndWakesSilentQueuedSeedOutbound() throws Exception {
        Path seedRoot = Files.createDirectory(tempDir.resolve("nat-seed"));
        Path recvRoot = Files.createDirectory(tempDir.resolve("nat-recv"));
        Path r1Root = Files.createDirectory(tempDir.resolve("nat-r1"));
        Path r2Root = Files.createDirectory(tempDir.resolve("nat-r2"));
        var policy = new TorrentPolicy();
        var natSeedOverrides = Map.<String, Object>of(
                "dht_restrict_routing_ips", false,
                "dht_restrict_search_ips", false,
                "enable_incoming_tcp", false,
                "enable_incoming_utp", false,
                "active_seeds", 1,
                "active_limit", 2);
        var dhtOverrides = Map.<String, Object>of(
                "dht_restrict_routing_ips", false,
                "dht_restrict_search_ips", false);
        var seedSettings = TorrentSessionSettings.startup("127.0.0.1:0", true, null, "", 0, 0, 50,
                NetworkProfile.HOME, natSeedOverrides);
        var r1Settings = TorrentSessionSettings.startup("127.0.0.2:0", true, null, "", 0, 0, 50,
                NetworkProfile.SERVER, dhtOverrides);
        var r2Settings = TorrentSessionSettings.startup("127.0.0.3:0", true, null, "", 0, 0, 50,
                NetworkProfile.SERVER, dhtOverrides);
        var recvSettings = TorrentSessionSettings.startup("127.0.0.4:0", true, null, "", 0, 0, 50,
                NetworkProfile.SERVER, dhtOverrides);

        var random = new Random(19);
        var entries = new ArrayList<TorrentSession.Manifest>();
        var metas = new ArrayList<Path>();
        String scope = "cn/stock/base/1d";
        for (int i = 0; i < 3; i++) {
            byte[] payload = new byte[32_768];
            random.nextBytes(payload);
            Path data = Files.write(seedRoot.resolve("nat-" + i + ".parquet"), payload);
            byte[] metaBytes = new TorrentBuilder().path(data.toFile()).flags(TorrentBuilder.V1_ONLY)
                    .pieceSize(16_384).generate().entry().bencode();
            Path meta = Files.write(seedRoot.resolve("nat-" + i + ".btmeta"), metaBytes);
            try (var info = new TorrentInfo(metaBytes)) {
                entries.add(new TorrentSession.Manifest(info.infoHashV1().toHex(), data.getFileName().toString(),
                        (long) payload.length, "magnet:?xt=urn:btih:" + info.infoHashV1().toHex(), scope));
            }
            metas.add(meta);
        }

        try (var sender = new TorrentSession(policy, seedRoot, true, null, seedSettings, null, 0,
                NetworkProfile.HOME, false, 0.0);
             var relay1 = new TorrentSession(policy, r1Root, true, null, r1Settings, null, 0,
                NetworkProfile.SERVER, false, 0.0);
             var relay2 = new TorrentSession(policy, r2Root, true, null, r2Settings, null, 0,
                NetworkProfile.SERVER, false, 0.0);
             var receiver = new TorrentSession(policy, recvRoot, true, null, recvSettings, null, 0,
                NetworkProfile.SERVER, false, 0.0)) {
            connectDhtMesh(sender, relay1, relay2, receiver);

            for (int i = 0; i < entries.size(); i++) {
                var e = entries.get(i);
                sender.add(e.identity(), metas.get(i), seedRoot, false, true, e.magnet(), e.scope());
            }
            assertEquals("nat", sender.stats().get("reachability"));

            var target = entries.get(2);
            Path recvStage = Files.createDirectories(recvRoot.resolve(target.identity()));
            Path recvMeta = Files.write(recvStage.resolve(target.name() + ".btmeta"), Files.readAllBytes(metas.get(2)));
            receiver.add(target.identity(), recvMeta, recvStage, false, false, target.magnet(), target.scope());

            long end = System.nanoTime() + 18_000_000_000L;
            while (System.nanoTime() < end) {
                sender.poll();
                relay1.poll();
                relay2.poll();
                receiver.poll();
                receiver.connect(List.of());
                if (Boolean.TRUE.equals(receiver.status(target.identity()).get("is_seeding"))) break;
                Thread.sleep(50);
            }
            assertEquals(Boolean.TRUE, receiver.status(target.identity()).get("is_seeding"),
                    () -> "sender=" + sender.stats() + " receiver=" + receiver.stats());
            assertArrayEquals(Files.readAllBytes(seedRoot.resolve("nat-2.parquet")),
                    Files.readAllBytes(recvStage.resolve(target.name())));
        }
    }

    @Test
    void networkProfilesConfigureBoundedDefaultsAndServerScaling() throws Exception {
        var homePack = TorrentSessionSettings.startup("127.0.0.1:0", true, null, "", 0, 0, 50,
                NetworkProfile.HOME, null);
        var serverPack = TorrentSessionSettings.startup("127.0.0.1:0", true, null, "", 0, 0, 50,
                NetworkProfile.SERVER, null);
        var policy = new TorrentPolicy();
        try (var home = new TorrentSession(policy, Files.createDirectory(tempDir.resolve("prof-home")),
                true, null, homePack, null, 64, NetworkProfile.HOME, false, 45.0);
             var server = new TorrentSession(policy, Files.createDirectory(tempDir.resolve("prof-server")),
                true, null, serverPack, null, 128, NetworkProfile.SERVER, false, 0.0)) {
            assertEquals(50, ((Number) home.settings().get("connections_limit")).intValue());
            assertEquals(8000, ((Number) home.settings().get("dht_upload_rate_limit")).intValue());
            assertEquals("home", home.stats().get("network_profile"));

            assertEquals(200, ((Number) server.settings().get("connections_limit")).intValue());
            assertEquals(32000, ((Number) server.settings().get("dht_upload_rate_limit")).intValue());
            assertEquals(128, ((Number) server.settings().get("active_seeds")).intValue());
            assertEquals("server", server.stats().get("network_profile"));
            assertEquals("reachable", server.stats().get("reachability"));
        }
    }

    private static void connectDhtMesh(TorrentSession... nodes) throws InterruptedException {
        for (var node : nodes) assertTrue(node.awaitListener(0));
        for (int i = 0; i < nodes.length; i++) {
            int portI = ((Number) nodes[i].listener().get("listen_port")).intValue();
            String ipI = "127.0.0." + (i + 1);
            for (int j = 0; j < nodes.length; j++) {
                if (i != j) nodes[j].addDhtNode(new TorrentSession.Endpoint(ipI, portI));
            }
        }
        long deadline = System.nanoTime() + 4_000_000_000L;
        while (System.nanoTime() < deadline) {
            boolean ready = true;
            for (var node : nodes) {
                node.poll();
                @SuppressWarnings("unchecked")
                var metrics = (Map<String, Object>) node.stats().get("metrics");
                Number dhtNodes = (Number) metrics.get("dht.dht_nodes");
                if (dhtNodes == null || dhtNodes.longValue() < 2) ready = false;
            }
            if (ready) break;
            Thread.sleep(50);
        }
    }
}
