package org.freequantdb.common.jobs;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

class AsyncOperationsTest {
    @Test
    void nativeIoCompletesWithOriginalResultOrCause() throws Exception {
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
            assertFalse(job.isDone());
            release.countDown();
            assertTimeoutPreemptively(Duration.ofSeconds(2), () ->
                    assertEquals(Map.of("value", 42), operations.await(job)));
            var error = operations.submit(() -> { throw new IllegalStateException("lost disk"); });
            var failure = assertThrows(IllegalArgumentException.class, () -> operations.await(error));
            assertEquals("lost disk", failure.getCause().getMessage());
        } finally {
            release.countDown();
            operations.close();
        }
    }
}
