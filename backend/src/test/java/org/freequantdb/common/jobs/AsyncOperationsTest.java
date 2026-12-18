package org.freequantdb.common.jobs;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

class AsyncOperationsTest {
    @Test
    void waitingForNativeIoReturnsADeferredReplyAndConsumesTheResult() throws Exception {
        var operations = new AsyncOperations();
        var release = new CountDownLatch(1);
        try {
            var job = operations.submit(() -> {
                try {
                    release.await();
                    return Map.of("value", 42);
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(error);
                }
            });
            var request = Map.of("id", job.get("id"));
            var response = assertTimeoutPreemptively(Duration.ofSeconds(2), () ->
                    assertInstanceOf(CompletionStage.class, operations.handle("async.result", request)));
            assertFalse(response.toCompletableFuture().isDone());
            release.countDown();
            assertEquals(Map.of("value", 42, "ready", true), response.toCompletableFuture().get(2, TimeUnit.SECONDS));
            assertThrows(IllegalArgumentException.class, () -> operations.handle("async.result", request));
        } finally {
            release.countDown();
            operations.close();
        }
    }
}
