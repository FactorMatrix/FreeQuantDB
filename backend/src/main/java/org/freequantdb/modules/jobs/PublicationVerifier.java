package org.freequantdb.modules.jobs;

import org.freequantdb.infrastructure.metainfo.TorrentJobs;
import org.freequantdb.infrastructure.metainfo.TorrentValidation;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;
import org.freequantdb.modules.storage.service.SnapshotFiles;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Resolve identities from the local inventory. Never accept file paths from job submissions. */
@Service
public final class PublicationVerifier {
    private final InventoryQueryStorage inventory;

    public PublicationVerifier(InventoryQueryStorage inventory) {
        this.inventory = inventory;
    }

    @SuppressWarnings("unchecked")
    public List<Map<String,Object>> verify(WorkerRoot root, String database, List<String> ids) throws IOException {
        var entries = (Map<String,Map<String,Object>>) inventory.inventoryByHash(
                Map.of("path", database, "ids", ids));
        var verified = new ArrayList<Map<String,Object>>();
        for (String id : ids) {
            var entry = entries.get(id);
            if (entry == null) throw new IllegalArgumentException("Unknown publication identity");
            var file = SnapshotFiles.immutable(root.checked(), entry);
            var torrent = SnapshotFiles.metadata(root.checked(), entry);
            TorrentValidation.checkCached(torrent, id, file.getFileName().toString(), entry.get("size"));
            if (!TorrentJobs.verify(file, TorrentValidation.readMetadata(torrent)))
                throw new IllegalStateException("Published file failed piece verification: " + id);
            verified.add(entry);
        }
        return verified;
    }
}
