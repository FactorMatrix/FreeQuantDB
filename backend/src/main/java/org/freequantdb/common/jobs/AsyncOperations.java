package org.freequantdb.common.jobs;

import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.io.UncheckedIOException;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/** Isolate disk-heavy checks, remote requests and transfer commits from metadata reads. */
@Service
public final class AsyncOperations {
    private static ExecutorService pool(String name, int threads) {
        var sequence = new AtomicInteger();
        var pool = new ThreadPoolExecutor(threads, threads, 30, TimeUnit.SECONDS, new ArrayBlockingQueue<>(128), r -> {
            var thread = new Thread(r, "fqdb-" + name + "-" + sequence.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        });
        pool.allowCoreThreadTimeOut(true);
        return pool;
    }

    private final ExecutorService workers = pool("metadata", 2);
    private final ExecutorService commits = pool("settle", 1);
    private final ExecutorService network = pool("mirror", 2);
    private final ExecutorService scans = pool("inspection", Math.min(2, Runtime.getRuntime().availableProcessors()));

    public <T> CompletableFuture<T> settle(Supplier<T> task) { return submit(commits, task); }
    public <T> CompletableFuture<T> inspect(Supplier<T> task) { return submit(scans, task); }
    public <T> CompletableFuture<T> remote(IoTask<T> task) { return io(network, task); }

    @FunctionalInterface
    public interface IoTask<T> { T run() throws IOException; }

    public <T> CompletableFuture<T> io(IoTask<T> task) {
        return io(workers, task);
    }

    public <T> CompletableFuture<T> io(Executor executor, IoTask<T> task) {
        return submit(executor, () -> {
            try { return task.run(); }
            catch (IOException error) { throw new UncheckedIOException(error.getMessage(), error); }
        });
    }

    public <T> CompletableFuture<T> submit(Supplier<T> operation) {
        return submit(workers, operation);
    }

    public <T> CompletableFuture<T> submit(Executor executor, Supplier<T> operation) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return operation.get();
            } catch (org.freequantdb.common.StorageException error) {
                throw error;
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

    @PreDestroy void close() {
        for (var pool : java.util.List.of(workers, commits, network, scans)) pool.shutdown();
    }
}
