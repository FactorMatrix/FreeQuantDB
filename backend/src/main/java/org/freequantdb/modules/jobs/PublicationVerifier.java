package org.freequantdb.modules.jobs;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.freequantdb.infrastructure.execution.ExecutionConfig;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.infrastructure.metainfo.TorrentJobs;
import org.freequantdb.infrastructure.metainfo.TorrentValidation;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;
import org.freequantdb.modules.storage.service.SnapshotFiles;
import org.springframework.stereotype.Service;

/** Resolve identities from the local inventory. Never accept file paths from job submissions. */
@Service
public final class PublicationVerifier {
    private final InventoryQueryStorage inventory;
    private final ExecutionRouter router;

    public PublicationVerifier(InventoryQueryStorage inventory, ExecutionRouter router) {
        this.inventory = inventory;
        this.router = router;
    }

    @SuppressWarnings("unchecked")
    public List<Map<String,Object>> verify(WorkerRoot root, String database, List<String> ids) throws IOException {
        return verify(root, database, ids, ExecutionConfig.local());
    }

    @SuppressWarnings("unchecked")
    public List<Map<String,Object>> verify(WorkerRoot root, String database, List<String> ids, ExecutionConfig exec)
            throws IOException {
        var entries = (Map<String,Map<String,Object>>) inventory.inventoryByHash(
                Map.of("path", database, "ids", ids));
        if (exec != null && exec.isSsh()) {
            Path localRoot = root.checked();
            var items = new ArrayList<Map<String, Object>>(ids.size());
            var ordered = new ArrayList<Map<String, Object>>(ids.size());
            for (String id : ids) {
                var entry = entries.get(id);
                if (entry == null) throw new IllegalArgumentException("Unknown publication identity");
                ordered.add(entry);
                Path file = SnapshotFiles.immutable(localRoot, entry);
                Path torrent = SnapshotFiles.metadata(localRoot, entry);
                var item = new LinkedHashMap<String, Object>();
                item.put("id", id);
                item.put("file", localRoot.relativize(file).toString().replace(java.io.File.separatorChar, '/'));
                item.put("metadata_file", localRoot.relativize(torrent).toString().replace(java.io.File.separatorChar, '/'));
                item.put("size", entry.get("size"));
                items.add(item);
            }
            var payload = new LinkedHashMap<String, Object>();
            String rootId = ExecutionRouter.readRootId(localRoot);
            if (rootId != null) payload.put("expected_root_id", rootId);
            payload.put("items", items);
            var remote = router.executeRemote(exec, "publication.verify_batch", payload, Duration.ofMinutes(30), null);
            var rows = (List<Map<String, Object>>) remote.get("results");
            if (rows == null || rows.size() != ids.size()) {
                throw new IllegalStateException("远程校验返回结果数量不匹配。");
            }
            for (int i = 0; i < rows.size(); i++) {
                if (!Boolean.TRUE.equals(rows.get(i).get("valid"))) {
                    throw new IllegalStateException("Published file failed piece verification: " + ids.get(i)
                            + (rows.get(i).get("error") != null ? " (" + rows.get(i).get("error") + ")" : ""));
                }
            }
            return ordered;
        }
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
