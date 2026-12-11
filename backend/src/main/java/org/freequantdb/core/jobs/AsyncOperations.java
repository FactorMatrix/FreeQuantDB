package org.freequantdb.core.jobs;

import jakarta.annotation.PreDestroy;
import org.freequantdb.core.management.ManagementDomain;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/** Execute bounded native I/O without blocking management requests. */
@Service
public class AsyncOperations implements ManagementDomain {
    private static final long RETENTION_NANOS = Duration.ofMinutes(10).toNanos();
    private final ExecutorService workers = Executors.newFixedThreadPool(2);
    private final ConcurrentHashMap<String, Job> jobs = new ConcurrentHashMap<>();
    private static final class Job {
        final CompletableFuture<Map<String, Object>> future;
        volatile long accessed;
        Job(CompletableFuture<Map<String, Object>> future, long accessed) { this.future = future; this.accessed = accessed; }
    }
    public Map<String, Object> submit(Supplier<Map<String, Object>> operation) {
        return submit(workers, operation);
    }

    public Map<String, Object> submit(Executor executor, Supplier<Map<String, Object>> operation) {
        long now = System.nanoTime();
        jobs.entrySet().removeIf(item -> item.getValue().future.isDone()
                && now - item.getValue().accessed > RETENTION_NANOS);
        var future = CompletableFuture.supplyAsync(operation, executor);
        try {
            var result = new LinkedHashMap<>(future.get(2, TimeUnit.MILLISECONDS));
            result.put("ready", true);
            return result;
        } catch (TimeoutException ignored) {
            // Longer I/O is polled without holding a management thread.
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalArgumentException("Native I/O submission interrupted", error);
        } catch (ExecutionException error) {
            throw new IllegalArgumentException("Native I/O operation failed: " + error.getCause().getMessage());
        }
        String id = UUID.randomUUID().toString();
        jobs.put(id, new Job(future, now));
        return Map.of("id", id);
    }
    @Override public Set<String> operations() { return Set.of("async.result"); }
    @Override public Object handle(String operation, Map<String, Object> args) {
        if (!(args.get("id") instanceof String id)) throw new IllegalArgumentException("Missing native I/O job ID");
        Job job = jobs.get(id);
        if (job == null) throw new IllegalArgumentException("Unknown native I/O job");
        job.accessed = System.nanoTime();
        if (!job.future.isDone()) return Map.of("ready", false);
        jobs.remove(id, job);
        try {
            var result = new LinkedHashMap<>(job.future.join());
            result.put("ready", true);
            return result;
        } catch (CompletionException error) {
            throw new IllegalArgumentException("Native I/O operation failed: " + error.getCause().getMessage());
        }
    }
    @PreDestroy void close() { workers.shutdownNow(); }
}
