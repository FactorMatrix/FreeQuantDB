package org.freequantdb.infrastructure.torrent;

import org.freequantdb.infrastructure.sqlite.WorkerRoot;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class ResumeDataWriterTest {
    @TempDir Path root;

    @Test
    void slowDiskDoesNotBlock540AlertsAndLatestResumeSurvives() throws Exception {
        var entered = new CountDownLatch(1);
        var gate = new CountDownLatch(1);
        var writes = new AtomicInteger();
        var writer = new ResumeDataWriter(WorkerRoot.forNativeSession(root), false, (dir, bytes) -> {
            writes.incrementAndGet();
            entered.countDown();
            await(gate);
            return Files.write(Files.createTempFile(dir,".resume-test-", ""), bytes);
        });
        int count = 540;
        var first = "%040x".formatted(0);
        var discarded = "%040x".formatted(1);
        try {
            writer.offer(first, new byte[] {1});
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertTimeoutPreemptively(Duration.ofSeconds(2), () -> {
                for (int i = 1; i < count; i++) writer.offer("%040x".formatted(i), new byte[] {(byte)i});
                for (int i = 0; i < 200; i++) writer.offer(first, new byte[] {(byte)i});
                writer.discard(discarded);
                assertEquals(0, writer.capacity());
                assertArrayEquals(new byte[] {(byte)199}, writer.latest(first));
                assertNull(writer.latest(discarded));
            });
        } finally {
            gate.countDown();
            writer.close();
        }
        var state = root.resolve(".state/state");
        for (int i = 0; i < count; i++) {
            var file = state.resolve("%040x.fastresume".formatted(i));
            if (i == 1) assertFalse(Files.exists(file));
            else assertArrayEquals(new byte[] {(byte)(i == 0 ? 199 : i)}, Files.readAllBytes(file));
        }
        assertTrue(writes.get() <= count);
    }

    static void await(CountDownLatch gate) throws IOException {
        try {
            if (!gate.await(20,TimeUnit.SECONDS)) throw new IOException("Timed out waiting for test disk");
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IOException(error);
        }
    }
}
