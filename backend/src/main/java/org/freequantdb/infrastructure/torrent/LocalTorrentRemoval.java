package org.freequantdb.infrastructure.torrent;

import org.springframework.stereotype.Component;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

/** Exclude a native listener's reconcile/removal races through the final filesystem commit. */
@Component
public final class LocalTorrentRemoval {
    private final TorrentSessions torrents;
    public LocalTorrentRemoval(TorrentSessions torrents) { this.torrents = torrents; }

    public boolean commit(String id, Path root, Set<String> selected, List<String> retired, Supplier<Boolean> commit) {
        if (id == null) return commit.get();
        return torrents.withSession(id, session -> {
            if (!session.rootedAt(root)) throw new IllegalArgumentException("Unknown BitTorrent data root");
            if (selected.stream().anyMatch(session::moving)) throw new IllegalArgumentException("这些数据包正在校验或落盘，请稍后再删除。");
            for (String identity : selected) {
                session.remove(identity, TorrentSession.ResumeMode.JOURNAL);
                retired.add(identity);
            }
            return commit.get();
        });
    }
}
