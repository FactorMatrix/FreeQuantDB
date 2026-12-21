package org.freequantdb.modules.workbench.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.modules.catalog.service.CatalogPresentation;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.metainfo.TorrentJobs;
import org.freequantdb.infrastructure.metainfo.TorrentValidation;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.*;

@Service
public class CatalogPackageHash {
    private final LocalCatalogFiles catalog;
    private final InventoryQueryStorage inventory;
    private final AsyncOperations jobs;

    public CatalogPackageHash(LocalCatalogFiles catalog, InventoryQueryStorage inventory, AsyncOperations jobs) {
        this.catalog = catalog;
        this.inventory = inventory;
        this.jobs = jobs;
    }

    public CompletableFuture<Map<String,Object>> verifyHash(Map<String,Object> args) {
        return jobs.inspect(() -> {
            try { return Map.of("value", verify(Path.of((String) args.get("root")).toRealPath(), (String) args.get("path"))); }
            catch (IOException e) { throw new UncheckedIOException(e.getMessage(), e); }
        });
    }

    private static Map<String,Object> skipped(String status) {
        var result = new LinkedHashMap<String,Object>();
        result.put("status", status);
        result.put("method", null);
        return result;
    }

    Map<String,Object> verify(Path root, String descriptor) throws IOException {
        Object generation = LocalCatalogFiles.stamp(root);
        var row = catalog.visiblePackage(root, descriptor);
        String file = (String) row.get("file");
        Path path;
        List<Number> stamp;
        try {
            path = LocalFileEvidence.readable(root, file);
            stamp = LocalFileEvidence.stamp(path);
        } catch (NoSuchFileException missing) { return skipped("missing"); }
        if (stamp == null) return skipped("missing");
        String identity = (String) row.get("info_hash");
        String expected = (String) row.get("sha256");
        if (expected == null && identity != null) {
            Path database = LocalFileEvidence.checked(root, ".state/state/index.sqlite3");
            var known = CatalogManifest.map(inventory.inventoryByHash(Map.of("ids", List.of(identity), "path", database.toString())));
            expected = (String) CatalogPresentation.object(known, identity).get("sha256");
        }
        boolean valid;
        var result = new LinkedHashMap<String,Object>();
        if (expected != null) {
            String actual = HexFormat.of().formatHex(FileOperations.digest(path));
            result.put("method", "sha256"); result.put("expected", expected); result.put("actual", actual);
            valid = expected.equals(actual);
        } else {
            if (identity == null) return skipped("unavailable");
            String name = path.getFileName().toString();
            byte[] metadata;
            try {
                Path metadataFile = LocalFileEvidence.checked(root, ".state/history/" + identity + "/" + name + ".btmeta");
                metadata = TorrentValidation.readMetadata(metadataFile);
                TorrentValidation.checkedMetadata(metadata, identity, name, row.get("size_bytes"), false);
            } catch (IOException | RuntimeException unavailable) { return skipped("unavailable"); }
            valid = TorrentJobs.verify(path, metadata);
            result.put("method", "bt_pieces");
        }
        if (!Objects.equals(generation, LocalCatalogFiles.stamp(root)) || !row.equals(catalog.visiblePackage(root, descriptor))
                || !sameFile(root, file, stamp))
            throw new IllegalArgumentException("文件或磁力目录在校验期间发生了变化，请重新校验。");
        result.put("status", valid ? "verified" : "mismatch");
        return result;
    }
    private static boolean sameFile(Path root, String file, List<Number> before) throws IOException {
        try { return before.equals(LocalFileEvidence.stamp(LocalFileEvidence.readable(root, file))); }
        catch (NoSuchFileException removed) { return false; }
    }
}
