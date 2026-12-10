package org.freequantdb.core.torrent;

import com.frostwire.jlibtorrent.TorrentBuilder;
import com.frostwire.jlibtorrent.TorrentInfo;
import jakarta.annotation.PreDestroy;
import org.freequantdb.core.management.ManagementDomain;
import org.springframework.stereotype.Service;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Generate native torrent metadata on a separate executor so large files do not block management. */
@Service
public class MetadataCreation implements ManagementDomain {
    private static final long RETENTION_NANOS = Duration.ofMinutes(10).toNanos();
    private final ExecutorService workers = Executors.newFixedThreadPool(2);
    private final ConcurrentHashMap<String, Job> jobs = new ConcurrentHashMap<>();

    private record Result(String identity, String metadata) {}
    private static final class Job {
        final CompletableFuture<Result> future;
        volatile long accessed;

        Job(CompletableFuture<Result> future, long accessed) {
            this.future = future;
            this.accessed = accessed;
        }
    }

    @Override
    public Set<String> operations() {
        return Set.of("torrent.create", "torrent.create_result");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "torrent.create" -> submit(args);
            case "torrent.create_result" -> result(args);
            default -> throw new IllegalArgumentException("Unknown torrent metadata request");
        };
    }

    private Object submit(Map<String, Object> args) {
        if (!(args.get("path") instanceof String name) || name.isEmpty()
                || !(args.get("piece_size") instanceof Integer pieceSize)
                || !(args.get("creator") instanceof String creator)) {
            throw new IllegalArgumentException("Invalid torrent metadata arguments");
        }
        Path path = Path.of(name).toAbsolutePath();
        long now = System.nanoTime();
        jobs.entrySet().removeIf(item -> item.getValue().future.isDone()
                && now - item.getValue().accessed > RETENTION_NANOS);
        String id = UUID.randomUUID().toString();
        var future = CompletableFuture.supplyAsync(() -> create(path, pieceSize, creator), workers);
        jobs.put(id, new Job(future, now));
        return Map.of("id", id);
    }

    private static Result create(Path path, int pieceSize, String creator) {
        try {
            byte[] metadata = new TorrentBuilder()
                    .path(path.toFile())
                    .flags(TorrentBuilder.V1_ONLY)
                    .pieceSize(pieceSize)
                    .creator(creator)
                    .generate().entry().bencode();
            try (TorrentInfo info = new TorrentInfo(metadata)) {
                return new Result(info.infoHashV1().toHex(), Base64.getEncoder().encodeToString(metadata));
            }
        } catch (Exception error) {
            throw new CompletionException(error);
        }
    }

    private Object result(Map<String, Object> args) {
        if (!(args.get("id") instanceof String id)) throw new IllegalArgumentException("Missing torrent job ID");
        Job job = jobs.get(id);
        if (job == null) throw new IllegalArgumentException("Unknown torrent metadata job");
        job.accessed = System.nanoTime();
        if (!job.future.isDone()) return Map.of("ready", false);
        jobs.remove(id, job);
        try {
            Result result = job.future.join();
            return Map.of("ready", true, "identity", result.identity(), "metadata", result.metadata());
        } catch (CompletionException error) {
            throw new IllegalArgumentException("Could not create torrent metadata: " + error.getCause().getMessage());
        }
    }

    @PreDestroy
    void close() {
        workers.shutdownNow();
    }
}
