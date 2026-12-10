package org.freequantdb.core.torrent;

import com.frostwire.jlibtorrent.AddTorrentParams;
import com.frostwire.jlibtorrent.AlertListener;
import com.frostwire.jlibtorrent.FileStorage;
import com.frostwire.jlibtorrent.SessionManager;
import com.frostwire.jlibtorrent.SessionParams;
import com.frostwire.jlibtorrent.SettingsPack;
import com.frostwire.jlibtorrent.TorrentFlags;
import com.frostwire.jlibtorrent.TorrentBuilder;
import com.frostwire.jlibtorrent.TorrentInfo;
import com.frostwire.jlibtorrent.alerts.Alert;
import com.frostwire.jlibtorrent.alerts.AlertType;
import com.frostwire.jlibtorrent.alerts.TorrentCheckedAlert;
import com.frostwire.jlibtorrent.swig.error_code;
import com.frostwire.jlibtorrent.swig.int_string_map;
import com.frostwire.jlibtorrent.swig.settings_pack;
import jakarta.annotation.PreDestroy;
import org.freequantdb.core.management.ManagementDomain;
import org.springframework.stereotype.Service;

import java.nio.file.Path;
import java.nio.file.Files;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Run native torrent hashing and checking independently of management request threads. */
@Service
public class TorrentJobs implements ManagementDomain {
    private static final long RETENTION_NANOS = Duration.ofMinutes(10).toNanos();
    private final ExecutorService workers = Executors.newFixedThreadPool(2);
    private final ConcurrentHashMap<String, Job> jobs = new ConcurrentHashMap<>();

    private static final class Job {
        final CompletableFuture<Map<String, Object>> future;
        volatile long accessed;

        Job(CompletableFuture<Map<String, Object>> future, long accessed) {
            this.future = future;
            this.accessed = accessed;
        }
    }

    @Override
    public Set<String> operations() {
        return Set.of("torrent.create", "torrent.verify_pieces", "torrent.result");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "torrent.create" -> submit(args);
            case "torrent.verify_pieces" -> submitVerification(args);
            case "torrent.result" -> result(args);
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
        return enqueue(() -> create(path, pieceSize, creator));
    }

    private Object submitVerification(Map<String, Object> args) {
        if (!(args.get("path") instanceof String name) || name.isEmpty()
                || !(args.get("metadata") instanceof String encoded)) {
            throw new IllegalArgumentException("Invalid torrent verification arguments");
        }
        Path path = Path.of(name).toAbsolutePath();
        byte[] metadata = Base64.getDecoder().decode(encoded);
        return enqueue(() -> verify(path, metadata));
    }

    private Object enqueue(java.util.function.Supplier<Map<String, Object>> operation) {
        long now = System.nanoTime();
        jobs.entrySet().removeIf(item -> item.getValue().future.isDone()
                && now - item.getValue().accessed > RETENTION_NANOS);
        String id = UUID.randomUUID().toString();
        var future = CompletableFuture.supplyAsync(operation, workers);
        jobs.put(id, new Job(future, now));
        return Map.of("id", id);
    }

    private static Map<String, Object> create(Path path, int pieceSize, String creator) {
        try {
            byte[] metadata = new TorrentBuilder()
                    .path(path.toFile())
                    .flags(TorrentBuilder.V1_ONLY)
                    .pieceSize(pieceSize)
                    .creator(creator)
                    .generate().entry().bencode();
            try (TorrentInfo info = new TorrentInfo(metadata)) {
                return Map.of("identity", info.infoHashV1().toHex(), "metadata", Base64.getEncoder().encodeToString(metadata));
            }
        } catch (Exception error) {
            throw new CompletionException(error);
        }
    }

    private static Map<String, Object> verify(Path path, byte[] metadata) {
        try (TorrentInfo info = new TorrentInfo(metadata)) {
            var files = info.files();
            int contentIndex = -1;
            for (int index = 0; index < files.numFiles(); index++) {
                if (files.padFileAt(index)) continue;
                if (contentIndex != -1 || files.fileFlags(index).and_(FileStorage.FLAG_SYMLINK).nonZero())
                    return Map.of("valid", false);
                contentIndex = index;
            }
            if (contentIndex < 0 || Files.size(path) != files.fileSize(contentIndex)) {
                return Map.of("valid", false);
            }
            // Checking runs in an isolated native session with all discovery and connections disabled.
            info.clearTrackers();
            info.setWebSeeds(List.of());
            SettingsPack settings = new SettingsPack().listenInterfaces("");
            settings.setEnableDht(false);
            settings.setEnableLsd(false);
            for (var option : List.of(settings_pack.bool_types.enable_upnp, settings_pack.bool_types.enable_natpmp,
                    settings_pack.bool_types.enable_outgoing_utp, settings_pack.bool_types.enable_outgoing_tcp,
                    settings_pack.bool_types.enable_incoming_utp, settings_pack.bool_types.enable_incoming_tcp)) {
                settings.setBoolean(option.swigValue(), false);
            }
            var verdict = new CompletableFuture<Boolean>();
            SessionManager session = new SessionManager();
            session.addListener(new AlertListener() {
                public int[] types() {
                    return AlertType.codes(AlertType.TORRENT_CHECKED, AlertType.TORRENT_ERROR, AlertType.FILE_ERROR);
                }
                public void alert(Alert<?> alert) {
                    if (alert instanceof TorrentCheckedAlert checked) {
                        verdict.complete(checked.handle().status().isSeeding());
                    } else {
                        verdict.completeExceptionally(new IllegalStateException(alert.message()));
                    }
                }
            });
            session.start(new SessionParams(settings));
            try {
                var params = new AddTorrentParams();
                params.torrentInfo(info);
                params.savePath(path.getParent().toString());
                var names = new int_string_map();
                names.put(contentIndex, path.getFileName().toString());
                params.swig().set_renamed_files(names);
                params.flags(params.flags()
                        .and_(TorrentFlags.AUTO_MANAGED.or_(TorrentFlags.PAUSED).or_(TorrentFlags.SEED_MODE).inv())
                        .or_(TorrentFlags.UPLOAD_MODE).or_(TorrentFlags.DISABLE_PEX)
                        .or_(TorrentFlags.DISABLE_DHT).or_(TorrentFlags.DISABLE_LSD));
                params.trackers(List.of());
                params.urlSeeds(List.of());
                params.peers(List.of());
                var error = new error_code();
                session.swig().add_torrent(params.swig(), error);
                if (error.value() != 0) throw new IllegalStateException(error.message());
                return Map.of("valid", verdict.join());
            } finally {
                session.stop();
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
            var result = new java.util.LinkedHashMap<>(job.future.join());
            result.put("ready", true);
            return result;
        } catch (CompletionException error) {
            throw new IllegalArgumentException("Torrent operation failed: " + error.getCause().getMessage());
        }
    }

    @PreDestroy
    void close() {
        workers.shutdownNow();
    }
}
