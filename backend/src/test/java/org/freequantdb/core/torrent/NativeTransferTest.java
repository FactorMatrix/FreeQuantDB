package org.freequantdb.core.torrent;

import com.frostwire.jlibtorrent.SessionManager;
import com.frostwire.jlibtorrent.SessionParams;
import com.frostwire.jlibtorrent.SettingsPack;
import com.frostwire.jlibtorrent.TcpEndpoint;
import com.frostwire.jlibtorrent.TorrentBuilder;
import com.frostwire.jlibtorrent.TorrentHandle;
import com.frostwire.jlibtorrent.TorrentInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Random;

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

        SessionManager sender = new SessionManager();
        SessionManager receiver = new SessionManager();
        try {
            sender.start(new SessionParams(loopbackSettings()));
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
                receiverHandle.flushCache();
                assertArrayEquals(expected, Files.readAllBytes(targetDirectory.resolve(source.getFileName())));
                assertEquals(19, info.numPieces());
            }
        } finally {
            receiver.stop();
            sender.stop();
        }
    }

    private static SettingsPack loopbackSettings() {
        SettingsPack settings = new SettingsPack().listenInterfaces("127.0.0.1:0");
        settings.setEnableDht(false);
        settings.setEnableLsd(false);
        return settings;
    }
}
