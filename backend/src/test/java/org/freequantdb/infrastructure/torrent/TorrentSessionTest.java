package org.freequantdb.infrastructure.torrent;


import com.frostwire.jlibtorrent.TorrentBuilder;
import com.frostwire.jlibtorrent.TorrentInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.Map;
import java.util.Random;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

class TorrentSessionTest {
    @TempDir Path directory;

    @Test
    void sessionDefaultsAllowUnlimitedUploadShareRatioAndSeedTime() throws Exception {
        Path root = Files.createDirectory(directory.resolve("unlimited"));
        try (var live = session(root)) {
            var current = live.settings();
            assertEquals(0, current.get("upload_rate_limit"));
            assertEquals(0, current.get("download_rate_limit"));
            assertEquals(Integer.MAX_VALUE, current.get("share_ratio_limit"));
            assertEquals(Integer.MAX_VALUE, current.get("seed_time_ratio_limit"));
            assertEquals(Integer.MAX_VALUE, current.get("seed_time_limit"));
        }
    }

    @Test
    void providerActivityOnlyCountsEligibleStationarySeeds() {
        var activity = new TorrentSession.SeedActivity(java.util.Set.of("seed", "moving", "unfinished"));
        activity.observe("seed", false, true, 0, 0);
        activity.observe("moving", true, true, 50, 2);
        activity.observe("unrelated", false, true, 200, 3);
        activity.observe("unfinished", false, false, 200, 3);
        assertEquals(java.util.Map.of("seeding", true, "connected", false, "uploading", false), activity.result());
        activity.observe("seed", false, true, 2, 1);
        assertEquals(java.util.Map.of("seeding", true, "connected", true, "uploading", true), activity.result());
    }

    @Test
    void restartRechecksStagingWhenResumeCheckpointMissesValidPieces() throws Exception {
        Path source = Files.createDirectory(directory.resolve("resume-source"));
        Path target = Files.createDirectory(directory.resolve("resume-target"));
        byte[] expected = new byte[128 * 1024];
        new Random(91).nextBytes(expected);
        Path payload = Files.write(source.resolve("synthetic.parquet"), expected);
        byte[] metadata = new TorrentBuilder().path(payload.toFile()).flags(TorrentBuilder.V1_ONLY)
                .pieceSize(16 * 1024).generate().entry().bencode();
        try (var info = new TorrentInfo(metadata)) {
            String id = info.infoHashV1().toHex();
            var manifest = new TorrentSession.Manifest(id, "synthetic.parquet", (long) expected.length, info.makeMagnetUri());
            Path cached = target.resolve(".state/history").resolve(id).resolve("synthetic.parquet.btmeta");
            Files.createDirectories(cached.getParent());
            Files.write(cached, metadata);
            Path staged = target.resolve(".state/staging").resolve(id).resolve("synthetic.parquet");
            Files.createDirectories(staged.getParent());
            Files.write(staged, new byte[expected.length]);
            Path resume = target.resolve(".state/state").resolve(id + ".fastresume");
            try (var first = session(target)) {
                first.startDownload(manifest);
                await(() -> {
                    first.poll();
                    first.saveResume(true);
                    return Files.isRegularFile(resume);
                }, "initial resume checkpoint was not saved");
            }
            var timestamp = Files.getLastModifiedTime(staged);
            try (var stream = Files.newOutputStream(staged, java.nio.file.StandardOpenOption.WRITE)) {
                stream.write(expected, 0, expected.length / 2);
            }
            Files.setLastModifiedTime(staged, timestamp);
            try (var restored = session(target)) {
                restored.startDownload(manifest);
                await(() -> {
                    restored.poll();
                    var status = restored.status(id);
                    return "DOWNLOADING".equals(status.get("state"))
                            && ((Number) status.get("progress")).doubleValue() >= 0.49;
                }, "existing valid pieces were not recovered from staging");
                assertFalse((Boolean) restored.status(id).get("is_seeding"));
                assertArrayEquals(java.util.Arrays.copyOf(expected, expected.length / 2),
                        java.util.Arrays.copyOf(Files.readAllBytes(staged), expected.length / 2));
            }
        }
    }

    @Test
    void trustedDownloadFlushPromotionAndRestartKeepTheOriginalSwarm() throws Exception {
        Path sourceRoot = Files.createDirectory(directory.resolve("source"));
        Path targetRoot = Files.createDirectory(directory.resolve("target"));
        Path staging = Files.createDirectories(targetRoot.resolve(".state/staging"));
        byte[] expected = new byte[100_000];
        new Random(42).nextBytes(expected);
        Path payload = Files.write(sourceRoot.resolve("synthetic.parquet"), expected);
        byte[] metadata = new TorrentBuilder().path(payload.toFile()).flags(TorrentBuilder.V1_ONLY)
                .pieceSize(16 * 1024).generate().entry().bencode();
        Path original = Files.write(sourceRoot.resolve("original.btmeta"), metadata);

        try (var info = new TorrentInfo(metadata);
             var seed = session(sourceRoot);
             var receiver = session(targetRoot)) {
            String identity = info.infoHashV1().toHex(), magnet = info.makeMagnetUri();
            seed.add(identity, original, sourceRoot, false, true, magnet);
            await(() -> seeding(seed, identity), "source has not checked its pieces");
            await(() -> endpoint(seed) > 0, "source TCP listener did not bind");
            seed.saveResume(true);
            await(() -> {
                seed.poll();
                return Files.isRegularFile(sourceRoot.resolve(".state/state").resolve(identity + ".fastresume"));
            }, "successful seed did not write changed resume data");

            receiver.addMagnet(identity, magnet, staging);
            var activeDownloads = new HashSet<String>();
            receiver.downloadIdentities(activeDownloads, false);
            assertEquals(Set.of(identity), activeDownloads);
            activeDownloads.clear();
            receiver.downloadIdentities(activeDownloads, true);
            assertTrue(activeDownloads.isEmpty());
            assertEquals(Boolean.FALSE, receiver.settings().get("close_redundant_connections"));
            var peers = List.of(new TorrentSession.Endpoint("127.0.0.1", endpoint(seed)));
            await(() -> {
                receiver.connect(peers);
                return Boolean.TRUE.equals(receiver.status(identity).get("has_metadata"));
            }, "metadata did not arrive");
            assertEquals(0L, receiver.status(identity).get("total_payload_download"));
            assertFalse(Files.exists(staging.resolve(payload.getFileName())));

            var manifest = new TorrentSession.Manifest(identity, payload.getFileName().toString(), (long) expected.length, magnet);
            assertTrue(receiver.acceptMetadata(manifest));
            receiver.downloadIdentities(activeDownloads, true);
            assertEquals(Set.of(identity), activeDownloads);
            await(() -> {
                receiver.connect(peers);
                receiver.poll();
                return seeding(receiver, identity);
            }, "validated payload did not complete");
            var rows = (Map<?, ?>) receiver.snapshot(true).get("torrents");
            var bulkStatus = (Map<?, ?>) ((Map<?, ?>) rows.get(identity)).get("status");
            assertEquals(true, bulkStatus.get("is_seeding"));
            assertTrue(Files.isSameFile(staging, Path.of((String) bulkStatus.get("save_path"))));
            assertThrows(IllegalArgumentException.class, () -> receiver.validateCompleted(manifest));
            await(() -> {
                receiver.poll();
                return receiver.flushed(identity);
            }, "native cache did not flush");
            assertEquals(expected.length, receiver.validateCompleted(manifest));
            assertEquals(Boolean.TRUE, receiver.settings().get("close_redundant_connections"));

            var cache = targetRoot.resolve(".state/history").resolve(identity).resolve("synthetic.parquet.btmeta");
            try (var cached = new TorrentInfo(Files.readAllBytes(cache))) {
                assertEquals(identity, cached.infoHashV1().toHex());
            }
            var local = staging.resolve(payload.getFileName());
            var installed = Files.createLink(cache.resolveSibling("synthetic.parquet"), local);
            receiver.promote(identity, local, installed);
            activeDownloads.clear();
            receiver.downloadIdentities(activeDownloads, false);
            assertTrue(activeDownloads.isEmpty());
            await(() -> {
                receiver.poll();
                return !Files.exists(local);
            }, "completed staging file has not been released");
            assertArrayEquals(expected, Files.readAllBytes(installed));
            receiver.close();
            assertTrue(Files.isRegularFile(targetRoot.resolve(".state/state").resolve(identity + ".fastresume")));

            try (var restored = session(targetRoot)) {
                restored.add(identity, cache, installed.getParent(), false, true, magnet);
                await(() -> seeding(restored, identity), "resume did not restore seeding");
                assertTrue(Files.isSameFile(installed.getParent(), Path.of((String) restored.status(identity).get("save_path"))));
            }
        }
    }

    @Test
    void nativeStatusStaysResponsiveWhileTheResumeDiskIsBlocked() throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var gate = new java.util.concurrent.CountDownLatch(1);
        var settings = TorrentSessionSettings.startup("127.0.0.1:0", false, null, "", 0, 0, 64);
        var payload = Files.writeString(directory.resolve("test.parquet"), "synthetic");
        var metadata = new TorrentBuilder().path(payload.toFile()).flags(TorrentBuilder.V1_ONLY)
                .pieceSize(16 * 1024).generate().entry().bencode();
        var metadataFile = Files.write(directory.resolve("test.btmeta"), metadata);
        try (var info = new TorrentInfo(metadata);
             var session = new TorrentSession(new TorrentPolicy(), directory, false, null, settings, (dir,bytes) -> {
                 entered.countDown();
                 ResumeDataWriterTest.await(gate);
                 return Files.write(Files.createTempFile(dir, ".resume-test-", ""), bytes);
             })) {
            try {
                var identity = info.infoHashV1().toHex();
                session.add(identity, metadataFile, directory, false, true, info.makeMagnetUri());
                await(() -> seeding(session, identity), "test seed did not pass piece check");
                session.saveResume(true);
                await(() -> { session.poll(); return entered.getCount() == 0; }, "no native resume reply");
                assertTimeoutPreemptively(Duration.ofSeconds(2), () -> {
                    session.poll();
                    assertTrue(seeding(session, identity));
                    assertTrue(endpoint(session) > 0);
                });
            } finally { gate.countDown(); }
        }
    }

    @Test
    @EnabledOnOs(OS.LINUX)
    void configuredRootAliasKeepsPathsInTheCanonicalRoot() throws Exception {
        Path real = Files.createDirectory(directory.resolve("real")).toRealPath();
        Path alias = Files.createSymbolicLink(directory.resolve("alias"), real);
        Path outside = Files.createDirectory(directory.resolve("outside"));
        Path escape = Files.createSymbolicLink(real.resolve("escape"), outside);
        Path existing = Files.writeString(real.resolve("existing"), "synthetic");

        assertEquals(existing, TorrentSessionFiles.inside(real, alias, alias.resolve("existing")));
        assertEquals(real.resolve("pending/packet"), TorrentSessionFiles.inside(real, alias, alias.resolve("pending/packet")));
        assertEquals(existing, TorrentSessionFiles.inside(real, alias, existing));
        assertThrows(IllegalArgumentException.class, () -> TorrentSessionFiles.inside(real, alias, outside.resolve("file")));
        assertThrows(IllegalArgumentException.class, () -> TorrentSessionFiles.inside(real, alias, alias.resolve("escape/file")));
        assertThrows(IllegalArgumentException.class, () -> TorrentSessionFiles.inside(real, alias, escape));
    }

    @Test
    void overlayUsesAConfirmedTcpPortAndCannotEnableClearnetDiscovery() throws Exception {
        var overlay = "127.0.0.1";
        var settings = TorrentSessionSettings.startup("0.0.0.0:0", true, overlay, "", 0, 0, 64);
        try (var session = new TorrentSession(new TorrentPolicy(), directory, true, overlay, settings)) {
            var endpoint = (List<?>) session.snapshot(false).get("overlay_endpoint");
            assertEquals(overlay, endpoint.get(0));
            assertTrue(session.confirmBoundOverlay(), "Operating system should confirm the native TCP listener");
            assertEquals(session.snapshot(false).get("listen_port"), endpoint.get(1));
            assertEquals(Boolean.FALSE, session.settings().get("enable_dht"));
            assertEquals(Boolean.FALSE, session.settings().get("enable_outgoing_utp"));
            assertThrows(IllegalArgumentException.class,
                    () -> session.apply(java.util.Map.of("enable_dht", true), null));
            assertThrows(IllegalArgumentException.class,
                    () -> session.apply(java.util.Map.of("max_retry_port_bind", 0), null));
        }
    }

    @Test
    void overlayEphemeralBindRetriesPastOccupiedPorts() throws Exception {
        try (var tcpBlocked = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            int blockedPort = tcpBlocked.getLocalPort();
            var targeted = TorrentSessionSettings.startup("0.0.0.0:0", false, "127.0.0.1", "", 0, 0, 64);
            targeted.listenInterfaces("127.0.0.1:" + blockedPort);
            try (var session = new TorrentSession(new TorrentPolicy(), directory, false, "127.0.0.1", targeted)) {
                assertTrue(session.confirmBoundOverlay());
                var endpoint = (List<?>) session.snapshot(false).get("overlay_endpoint");
                assertNotEquals(blockedPort, ((Number) endpoint.get(1)).intValue());
            }
        }
        try (var tcpProbe = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
             var udpBlocked = new DatagramSocket(tcpProbe.getLocalPort(), InetAddress.getByName("127.0.0.1"))) {
            int blockedPort = udpBlocked.getLocalPort();
            tcpProbe.close();
            var targeted = TorrentSessionSettings.startup("0.0.0.0:0", false, "127.0.0.1", "", 0, 0, 64);
            targeted.listenInterfaces("127.0.0.1:" + blockedPort);
            try (var session = new TorrentSession(new TorrentPolicy(), directory, false, "127.0.0.1", targeted)) {
                assertTrue(session.confirmBoundOverlay());
                if (!com.sun.jna.Platform.isWindows()) {
                    var endpoint = (List<?>) session.snapshot(false).get("overlay_endpoint");
                    assertNotEquals(blockedPort, ((Number) endpoint.get(1)).intValue());
                }
            }
        }
        for (int i = 0; i < 30; i++) {
            var settings = TorrentSessionSettings.startup("0.0.0.0:0", false, "127.0.0.1", "", 0, 0, 64);
            try (var session = new TorrentSession(new TorrentPolicy(), directory, false, "127.0.0.1", settings)) {
                assertTrue(session.confirmBoundOverlay());
                assertTrue(((Number) session.settings().get("max_retry_port_bind")).intValue() > 0);
            }
        }
    }

    private TorrentSession session(Path root) throws Exception {
        var settings = TorrentSessionSettings.startup("127.0.0.1:0", false, null, "", 0, 0, 64);
        return new TorrentSession(new TorrentPolicy(), root, false, null, settings);
    }

    private static int endpoint(TorrentSession session) {
        session.poll();
        return session.snapshot(false).get("loopback_tcp_port") instanceof Number port ? port.intValue() : 0;
    }

    private static boolean seeding(TorrentSession session, String identity) {
        return Boolean.TRUE.equals(session.status(identity).get("is_seeding"));
    }

    private static void await(BooleanSupplier condition, String message) throws InterruptedException {
        long end = System.nanoTime() + Duration.ofSeconds(25).toNanos();
        while (System.nanoTime() < end) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(40);
        }
        fail(message);
    }
}
