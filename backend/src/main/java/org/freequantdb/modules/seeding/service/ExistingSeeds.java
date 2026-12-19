package org.freequantdb.modules.seeding.service;

import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.infrastructure.metainfo.TorrentJobs;
import org.freequantdb.infrastructure.metainfo.TorrentValidation;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.download.model.MagnetEntries;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;
import org.freequantdb.modules.storage.repository.InventoryStorage;
import org.freequantdb.modules.storage.service.SnapshotFiles;
import org.freequantdb.modules.transfer.service.SeedingManagement;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Explicit provider startup may adopt a local copy only after proving its published BT identity. */
@Service
public final class ExistingSeeds {
    private final LocalCatalogFiles catalog;
    private final InventoryQueryStorage inventory;
    private final SnapshotFiles snapshots;

    public ExistingSeeds(LocalCatalogFiles catalog, InventoryQueryStorage inventory, SnapshotFiles snapshots) {
        this.catalog = catalog;
        this.inventory = inventory;
        this.snapshots = snapshots;
    }

    public List<Map<String,Object>> inspect(Path root, String database, Map<String,Object> settings) {
        var issues = new ArrayList<Map<String,Object>>();
        try {
            for (String name : LocalCatalogFiles.paths(root, null, ".parquet.json")) {
                Path data = LocalFileEvidence.checked(root, "data/" + name.substring(0, name.length() - 5));
                if (!Files.isRegularFile(data, LinkOption.NOFOLLOW_LINKS)) continue;
                try {
                    var descriptor = catalog.visiblePackage(root, name);
                    if (descriptor == null || !(descriptor.get("magnet") instanceof String magnet) || magnet.isBlank()) continue;
                    var entry = MagnetEntries.fromPackage(descriptor);
                    if (!SeedingManagement.selected(entry, settings)) continue;
                    if (inventory.inventoryActiveHash(Map.of("path", database, "key", InventoryStorage.key(entry))) != null)
                        continue;
                    String reason = adopt(root, data, entry);
                    if (reason != null) issues.add(Map.of("entry", entry, "reason", reason));
                } catch (IOException | IllegalArgumentException e) {
                    issues.add(Map.of("path", name, "reason", "data_invalid", "detail", e.toString()));
                }
            }
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
        return issues;
    }

    private String adopt(Path root, Path data, Map<String,Object> entry) throws IOException {
        String id = (String) entry.get("info_hash");
        Path metadata = SnapshotFiles.metadata(root, entry);
        var before = LocalFileEvidence.stamp(data);
        if (before == null) return "published_but_local_missing";
        long size = before.get(2).longValue();
        if (((Number)entry.get("size")).longValue() != size) return "data_invalid";
        if (Files.notExists(metadata, LinkOption.NOFOLLOW_LINKS)) {
            var candidate = TorrentJobs.create(data, 256 * 1024, "FreeQuantDB");
            if (!candidate.identity().equals(id)) return "missing_torrent_metadata";
            if (!before.equals(LocalFileEvidence.stamp(data))) return "data_invalid";
            FileOperations.writeAtomic(metadata, candidate.bytes(), true);
        } else {
            TorrentValidation.checkCached(metadata, id, data.getFileName().toString(), size);
            if (!TorrentJobs.verify(data, TorrentValidation.readMetadata(metadata))) return "data_invalid";
        }
        if (!before.equals(LocalFileEvidence.stamp(data))) return "data_invalid";
        snapshots.acceptDownload(root, entry, data, size);
        return null;
    }
}
