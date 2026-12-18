package org.freequantdb.infrastructure.torrent;

import com.frostwire.jlibtorrent.AddTorrentParams;
import com.frostwire.jlibtorrent.AlertListener;
import com.frostwire.jlibtorrent.Priority;
import com.frostwire.jlibtorrent.SessionManager;
import com.frostwire.jlibtorrent.SessionParams;
import com.frostwire.jlibtorrent.SettingsPack;
import com.frostwire.jlibtorrent.TcpEndpoint;
import com.frostwire.jlibtorrent.TorrentBuilder;
import com.frostwire.jlibtorrent.TorrentFlags;
import com.frostwire.jlibtorrent.TorrentHandle;
import com.frostwire.jlibtorrent.TorrentInfo;
import com.frostwire.jlibtorrent.alerts.Alert;
import com.frostwire.jlibtorrent.alerts.AlertType;
import com.frostwire.jlibtorrent.alerts.SaveResumeDataAlert;
import com.frostwire.jlibtorrent.swig.error_code;
import com.frostwire.jlibtorrent.swig.libtorrent;
import com.frostwire.jlibtorrent.swig.settings_pack;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Random;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/** Actual local BT: gate untrusted metadata, then restore the verified file from resume data. */
class NativeGuardResumeTest {
    @TempDir Path directory;

    @Test
    void removingUntrustedWebSeedsPreservesTheOriginalInfoHash() throws Exception {
        var info = new ByteArrayOutputStream();
        // The original dictionary deliberately has noncanonical key order.
        info.writeBytes("d4:name17:synthetic.parquet6:lengthi9e12:piece lengthi16384e6:pieces20:".getBytes(StandardCharsets.US_ASCII));
        info.writeBytes(MessageDigest.getInstance("SHA-1").digest("synthetic".getBytes(StandardCharsets.US_ASCII)));
        info.write('e');
        var torrent = new ByteArrayOutputStream();
        torrent.writeBytes("d8:announce20:https://example.test4:info".getBytes(StandardCharsets.US_ASCII));
        torrent.writeBytes(info.toByteArray());
        torrent.writeBytes("8:url-list20:https://example.teste".getBytes(StandardCharsets.US_ASCII));
        try (var original = new TorrentInfo(torrent.toByteArray())) {
            assertFalse(original.webSeeds().isEmpty());
            assertFalse(original.trackers().isEmpty());
            var hash = original.infoHashV1();
            assertEquals("65c333ca662e80b01b0e2adad7cd5a6097d553e7", hash.toHex());
            original.setWebSeeds(List.of());
            original.clearTrackers();
            try (var sanitized = new TorrentInfo(original.bencode())) {
                assertEquals(hash, sanitized.infoHashV1());
                assertTrue(sanitized.webSeeds().isEmpty());
                assertTrue(sanitized.trackers().isEmpty());
            }
        }
    }

    @Test
    void magnetCannotReceivePayloadUntilValidatedAndResumeRestoresSeeding() throws Exception {
        Path source = Files.createDirectory(directory.resolve("source"));
        Path target = Files.createDirectory(directory.resolve("target"));
        byte[] expected = new byte[300_000];
        new Random(42).nextBytes(expected);
        Path payload = Files.write(source.resolve("synthetic.parquet"), expected);
        byte[] metadata = new TorrentBuilder().path(payload.toFile()).flags(TorrentBuilder.V1_ONLY)
                .pieceSize(16 * 1024).generate().entry().bencode();
        SessionManager sender = null;
        SessionManager receiver = new SessionManager();
        try (TorrentInfo info = new TorrentInfo(metadata)) {
            sender = listeningSession();
            receiver.start(new SessionParams(settings()));
            sender.download(info, source.toFile());
            SessionManager sourceSession = sender;
            await(() -> {
                TorrentHandle handle = sourceSession.find(info.infoHashV1());
                return handle != null && handle.status().isSeeding();
            }, "Source did not verify its bytes");

            var params = AddTorrentParams.parseMagnetUri(info.makeMagnetUri());
            params.savePath(target.toString());
            var disabled = TorrentFlags.AUTO_MANAGED.or_(TorrentFlags.PAUSED).or_(TorrentFlags.SEED_MODE);
            params.flags(params.flags().and_(disabled.inv()).or_(TorrentFlags.UPLOAD_MODE)
                    .or_(libtorrent.getDefault_dont_download()).or_(TorrentFlags.DISABLE_DHT)
                    .or_(TorrentFlags.DISABLE_LSD).or_(TorrentFlags.DISABLE_PEX));
            var error = new error_code();
            var handle = new TorrentHandle(receiver.swig().add_torrent(params.swig(), error));
            assertFalse(error.failed(), error.message());
            handle.connectPeer(new TcpEndpoint("127.0.0.1", sender.listenPort()));
            await(() -> handle.status().hasMetadata(), "Magnet metadata did not arrive");
            Thread.sleep(300);
            assertEquals(0, handle.status().totalPayloadDownload(), "Unverified metadata allowed file data");
            try (var received = handle.torrentFile()) {
                assertEquals(info.infoHashV1(), received.infoHashV1());
                assertEquals(1, received.numFiles());
                assertEquals(expected.length, received.totalSize());
            }
            handle.prioritizeFiles(Priority.array(Priority.NORMAL, 1));
            handle.unsetFlags(TorrentFlags.UPLOAD_MODE.or_(libtorrent.getDefault_dont_download()));
            await(() -> handle.status().isSeeding(), "Verified download did not finish");
            var flushed = new CompletableFuture<Void>();
            receiver.addListener(new AlertListener() {
                public int[] types() { return AlertType.codes(AlertType.CACHE_FLUSHED); }
                public void alert(Alert<?> alert) { flushed.complete(null); }
            });
            handle.flushCache();
            flushed.get(15, TimeUnit.SECONDS);
            assertArrayEquals(expected, Files.readAllBytes(target.resolve(payload.getFileName())));

            var saved = new CompletableFuture<byte[]>();
            receiver.addListener(new AlertListener() {
                public int[] types() { return AlertType.codes(AlertType.SAVE_RESUME_DATA); }
                public void alert(Alert<?> alert) {
                    saved.complete(AddTorrentParams.writeResumeData(((SaveResumeDataAlert) alert).params()).bencode());
                }
            });
            handle.saveResumeData();
            byte[] resume = saved.get(15, TimeUnit.SECONDS);
            assertTrue(resume.length > 0);
            receiver.stop();
            receiver = new SessionManager();
            receiver.start(new SessionParams(settings()));
            var restored = AddTorrentParams.readResumeData(resume);
            restored.savePath(target.toString());
            restored.flags(restored.flags().and_(TorrentFlags.AUTO_MANAGED.or_(TorrentFlags.PAUSED).inv()));
            error = new error_code();
            var restoredHandle = new TorrentHandle(receiver.swig().add_torrent(restored.swig(), error));
            assertFalse(error.failed(), error.message());
            await(() -> restoredHandle.status().isSeeding(), "Resume did not restore seeding");
            assertArrayEquals(expected, Files.readAllBytes(target.resolve(payload.getFileName())));
        } finally {
            receiver.stop();
            if (sender != null) sender.stop();
        }
    }

    private static SessionManager listeningSession() throws Exception {
        for (int attempt = 0; attempt < 5; attempt++) {
            var session = new SessionManager();
            session.start(new SessionParams(settings()));
            long end = System.nanoTime() + Duration.ofSeconds(4).toNanos();
            while (session.listenPort() <= 0 && System.nanoTime() < end) Thread.sleep(50);
            if (session.listenPort() > 0) return session;
            session.stop();
        }
        throw new AssertionError("Source TCP listener did not start");
    }

    private static void await(BooleanSupplier condition, String message) throws InterruptedException {
        long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < end) Thread.sleep(50);
        assertTrue(condition.getAsBoolean(), message);
    }

    private static SettingsPack settings() {
        var settings = new SettingsPack().listenInterfaces("127.0.0.1:0");
        settings.setEnableDht(false);
        settings.setEnableLsd(false);
        settings.setInteger(settings_pack.int_types.alert_mask.swigValue(),
                Alert.STORAGE_NOTIFICATION.or_(Alert.STATUS_NOTIFICATION).or_(Alert.ERROR_NOTIFICATION).to_int());
        return settings;
    }
}
