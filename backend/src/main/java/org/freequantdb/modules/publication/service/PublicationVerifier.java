package org.freequantdb.modules.publication.service;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.freequantdb.infrastructure.execution.ExecutionConfig;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;
import org.freequantdb.modules.storage.service.SnapshotFiles;
import org.freequantdb.modules.validation.model.ValidationModels.FileVerificationRequest;
import org.freequantdb.modules.validation.service.FileIntegrityValidator;
import org.springframework.stereotype.Service;

/** Resolve published identities from inventory and verify via unified {@link FileIntegrityValidator}. */
@Service
public final class PublicationVerifier {
    private final InventoryQueryStorage inventory;
    private final ExecutionRouter router;
    private final FileIntegrityValidator validator;

    public PublicationVerifier(
            InventoryQueryStorage inventory,
            ExecutionRouter router,
            FileIntegrityValidator validator) {
        this.inventory = inventory;
        this.router = router;
        this.validator = validator;
    }

    @SuppressWarnings("unchecked")
    public List<Map<String, Object>> verify(WorkerRoot root, String database, List<String> ids) throws IOException {
        return verify(root, database, ids, ExecutionConfig.local());
    }

    @SuppressWarnings("unchecked")
    public List<Map<String, Object>> verify(WorkerRoot root, String database, List<String> ids, ExecutionConfig exec)
            throws IOException {
        var entries = (Map<String, Map<String, Object>>) inventory.inventoryByHash(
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
        var verified = new ArrayList<Map<String, Object>>();
        Path localRoot = root.checked();
        for (String id : ids) {
            var entry = entries.get(id);
            if (entry == null) throw new IllegalArgumentException("Unknown publication identity");
            Path file = SnapshotFiles.immutable(localRoot, entry);
            Long expectedSize = entry.get("size") instanceof Number n ? n.longValue() : null;
            var check = validator.verify(FileVerificationRequest.btPiecesOnly(localRoot, file, id, expectedSize, false));
            if (!check.valid()) {
                throw new IllegalStateException("Published file failed piece verification: " + id
                        + (check.detail() != null ? " (" + check.detail() + ")" : ""));
            }
            verified.add(entry);
        }
        return verified;
    }
}
