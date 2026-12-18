package org.freequantdb.infrastructure.torrent;

import com.frostwire.jlibtorrent.SessionManager;
import com.frostwire.jlibtorrent.AlertListener;
import com.frostwire.jlibtorrent.SessionParams;
import com.frostwire.jlibtorrent.SettingsPack;
import com.frostwire.jlibtorrent.TcpEndpoint;
import com.frostwire.jlibtorrent.TorrentBuilder;
import com.frostwire.jlibtorrent.TorrentHandle;
import com.frostwire.jlibtorrent.TorrentInfo;
import com.frostwire.jlibtorrent.alerts.Alert;
import com.frostwire.jlibtorrent.alerts.AlertType;
import com.frostwire.jlibtorrent.swig.settings_pack;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class NativeTransferTest {
    @TempDir Path directory;

    @Test
    void javaSessionsTransferAndVerifyAnEntireTorrentWithoutDiscovery() throws Exception {
        Path sourceDirectory = Files.createDirectory(directory.resolve("source"));
        Path targetDirectory = Files.createDirectory(directory.resolve("target"));
        byte[] expected = new byte[300_000];
        new Random(123).nextBytes(expected);
        Path source = Files.write(sourceDirectory.resolve("synthetic.parquet"), expected);

        SessionManager sender = null;
        SessionManager receiver = new SessionManager();
        try {
            // Windows can reserve an ephemeral UDP port even after libtorrent picks it.
            // Retry with a fresh session, but still require a real listening TCP endpoint.
            for (int attempt = 0; attempt < 5; attempt++) {
                sender = new SessionManager();
                sender.start(new SessionParams(loopbackSettings()));
                long listenDeadline = System.nanoTime() + Duration.ofSeconds(4).toNanos();
                while (sender.listenPort() <= 0 && System.nanoTime() < listenDeadline) Thread.sleep(50);
                if (sender.listenPort() > 0) break;
                sender.stop();
                sender = null;
            }
            assertNotNull(sender, "Source TCP listener did not start after retries");
            receiver.start(new SessionParams(loopbackSettings()));
            byte[] metadata = new TorrentBuilder()
                    .path(source.toFile())
                    .flags(TorrentBuilder.V1_ONLY)
                    .pieceSize(16 * 1024)
                    .generate().entry().bencode();
            try (TorrentInfo info = new TorrentInfo(metadata)) {
                sender.download(info, sourceDirectory.toFile());
                receiver.download(info, targetDirectory.toFile());

                long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                TorrentHandle senderHandle = null;
                TorrentHandle receiverHandle = null;
                while (System.nanoTime() < deadline) {
                    senderHandle = sender.find(info.infoHashV1());
                    receiverHandle = receiver.find(info.infoHashV1());
                    if (senderHandle != null && receiverHandle != null
                            && senderHandle.status().isSeeding() && sender.listenPort() > 0) break;
                    Thread.sleep(50);
                }
                assertNotNull(senderHandle, "Source torrent did not appear");
                assertNotNull(receiverHandle, "Target torrent did not appear");
                assertTrue(senderHandle.status().isSeeding(), "Source torrent did not verify");
                assertTrue(sender.listenPort() > 0, "Source TCP listener did not start");

                receiverHandle.connectPeer(new TcpEndpoint("127.0.0.1", sender.listenPort()));
                while (System.nanoTime() < deadline && !receiverHandle.status().isSeeding()) Thread.sleep(50);
                assertTrue(receiverHandle.status().isSeeding(), "Transfer did not finish");
                var flushed = new CompletableFuture<Void>();
                receiver.addListener(new AlertListener() {
                    public int[] types() { return AlertType.codes(AlertType.CACHE_FLUSHED); }
                    public void alert(Alert<?> alert) { flushed.complete(null); }
                });
                receiverHandle.flushCache();
                // flushCache is asynchronous; seeding can start before bytes reach the filesystem.
                flushed.get(15, TimeUnit.SECONDS);
                assertArrayEquals(expected, Files.readAllBytes(targetDirectory.resolve(source.getFileName())));
                assertEquals(19, info.numPieces());
            }
        } finally {
            receiver.stop();
            if (sender != null) sender.stop();
        }
    }

    private static SettingsPack loopbackSettings() {
        SettingsPack settings = new SettingsPack().listenInterfaces("127.0.0.1:0");
        settings.setEnableDht(false);
        settings.setEnableLsd(false);
        settings.setInteger(settings_pack.int_types.alert_mask.swigValue(),
                Alert.STORAGE_NOTIFICATION.or_(Alert.STATUS_NOTIFICATION).or_(Alert.ERROR_NOTIFICATION).to_int());
        return settings;
    }
}
