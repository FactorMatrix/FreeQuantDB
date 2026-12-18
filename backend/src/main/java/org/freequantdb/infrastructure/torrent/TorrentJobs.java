package org.freequantdb.infrastructure.torrent;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.interfaces.sdk.ManagementDomain;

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
import org.springframework.stereotype.Service;

import java.nio.file.Path;
import java.nio.file.Files;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/** Run native torrent hashing and checking independently of management request threads. */
@Service
public class TorrentJobs implements ManagementDomain {
    private final AsyncOperations jobs;

    public TorrentJobs(AsyncOperations jobs) { this.jobs = jobs; }

    @Override
    public Set<String> operations() {
        return Set.of("torrent.create", "torrent.verify_pieces");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "torrent.create" -> submit(args);
            case "torrent.verify_pieces" -> submitVerification(args);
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
        return jobs.submit(() -> {
            var torrent = create(path, pieceSize, creator);
            return Map.of("identity", torrent.identity(), "metadata", Base64.getEncoder().encodeToString(torrent.bytes()));
        });
    }

    private Object submitVerification(Map<String, Object> args) {
        if (!(args.get("path") instanceof String name) || name.isEmpty()
                || !(args.get("metadata") instanceof String encoded)) {
            throw new IllegalArgumentException("Invalid torrent verification arguments");
        }
        Path path = Path.of(name).toAbsolutePath();
        byte[] metadata = Base64.getDecoder().decode(encoded);
        return jobs.submit(() -> Map.of("valid", verify(path, metadata)));
    }

    public record Metadata(String identity, byte[] bytes) {}

    public static Metadata create(Path path, int pieceSize, String creator) {
        try {
            byte[] metadata = new TorrentBuilder()
                    .path(path.toFile())
                    .flags(TorrentBuilder.V1_ONLY)
                    .pieceSize(pieceSize)
                    .creator(creator)
                    .generate().entry().bencode();
            try (TorrentInfo info = new TorrentInfo(metadata)) {
                return new Metadata(info.infoHashV1().toHex(), metadata);
            }
        } catch (Exception error) {
            throw new CompletionException(error);
        }
    }

    public static boolean verify(Path path, byte[] metadata) {
        try (TorrentInfo info = new TorrentInfo(metadata)) {
            var files = info.files();
            int contentIndex = -1;
            for (int index = 0; index < files.numFiles(); index++) {
                if (files.padFileAt(index)) continue;
                if (contentIndex != -1 || files.fileFlags(index).and_(FileStorage.FLAG_SYMLINK).nonZero())
                    return false;
                contentIndex = index;
            }
            if (contentIndex < 0 || Files.size(path) != files.fileSize(contentIndex)) {
                return false;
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
                return verdict.join();
            } finally {
                session.stop();
            }
        } catch (Exception error) {
            throw new CompletionException(error);
        }
    }

}
