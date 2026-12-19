package org.freequantdb.common.jobs;

import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Supplier;

/** Native I/O shares a bounded worker pool. No ticket registry or result polling. */
@Service
public final class AsyncOperations {
    private final ExecutorService workers = Executors.newFixedThreadPool(2);

    public <T> CompletableFuture<T> submit(Supplier<T> operation) {
        return submit(workers, operation);
    }

    public <T> CompletableFuture<T> submit(Executor executor, Supplier<T> operation) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return operation.get();
            } catch (RuntimeException error) {
                throw new IllegalArgumentException("Native I/O operation failed: " + error.getMessage(), error);
            }
        }, executor);
    }

    public <T> T await(CompletableFuture<T> submitted) {
        try {
            return submitted.join();
        } catch (CompletionException error) {
            if (error.getCause() instanceof RuntimeException cause) throw cause;
            throw error;
        }
    }

    @PreDestroy void close() { workers.shutdownNow(); }
}
