package org.freequantdb.modules.workbench.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.modules.catalog.service.CatalogPresentation;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.execution.ExecutionConfig;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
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
import java.time.Duration;
import java.util.*;

@Service
public class CatalogPackageHash {
    private final LocalCatalogFiles catalog;
    private final InventoryQueryStorage inventory;
    private final AsyncOperations jobs;
    private final ExecutionRouter router;

    public CatalogPackageHash(LocalCatalogFiles catalog, InventoryQueryStorage inventory,
                              AsyncOperations jobs, ExecutionRouter router) {
        this.catalog = catalog;
        this.inventory = inventory;
        this.jobs = jobs;
        this.router = router;
    }

    public CompletableFuture<Map<String,Object>> verifyHash(Map<String,Object> args) {
        return jobs.inspect(() -> {
            try {
                Path root = Path.of((String) args.get("root")).toRealPath();
                ExecutionConfig exec = args.get("execution_config") instanceof ExecutionConfig c
                        ? c : ExecutionConfig.local();
                return Map.of("value", verify(root, (String) args.get("path"), exec));
            } catch (IOException e) { throw new UncheckedIOException(e.getMessage(), e); }
        });
    }

    public CompletableFuture<Map<String, Object>> verifyBatch(
            Path root, List<String> descriptors, ExecutionConfig exec) {
        return jobs.inspect(() -> {
            try {
                return Map.of("value", verifyBatchSync(root.toRealPath(), descriptors, exec));
            } catch (IOException e) { throw new UncheckedIOException(e.getMessage(), e); }
        });
    }

    private static Map<String,Object> skipped(String status) {
        var result = new LinkedHashMap<String,Object>();
        result.put("status", status);
        result.put("method", null);
        return result;
    }

    Map<String,Object> verify(Path root, String descriptor) throws IOException {
        return verify(root, descriptor, ExecutionConfig.local());
    }

    Map<String,Object> verify(Path root, String descriptor, ExecutionConfig exec) throws IOException {
        if (exec != null && exec.isSsh()) {
            Map<String, Object> batch = verifyBatchSync(root, List.of(descriptor), exec);
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> rows = (List<Map<String, Object>>) batch.get("results");
            if (rows == null || rows.isEmpty()) throw new IllegalStateException("远程校验未返回结果。");
            var row = new LinkedHashMap<>(rows.get(0));
            row.put("execution_location", exec.locationLabel());
            if ("error".equals(row.get("status"))) {
                throw new IllegalStateException(Objects.toString(row.get("error"), "远程校验失败"));
            }
            return row;
        }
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
        result.put("execution_location", ExecutionConfig.MODE_LOCAL);
        return result;
    }

    /** Resolve expected SHA-256 values from local SQLite once, then execute the entire batch locally or via one SSH session. */
    private Map<String, Object> verifyBatchSync(Path root, List<String> descriptors, ExecutionConfig exec) throws IOException {
        if (exec != null && exec.isSsh()) {
            Path database = LocalFileEvidence.checked(root, ".state/state/index.sqlite3");
            var rows = new ArrayList<Map<String, Object>>(descriptors.size());
            var needLookup = new ArrayList<String>();
            for (String descriptor : descriptors) {
                var pkg = catalog.visiblePackage(root, descriptor);
                rows.add(pkg);
                if (pkg.get("sha256") == null && pkg.get("info_hash") instanceof String id && !id.isBlank()) {
                    needLookup.add(id);
                }
            }
            Map<String, Object> known = needLookup.isEmpty() ? Map.of()
                    : CatalogManifest.map(inventory.inventoryByHash(Map.of("ids", needLookup, "path", database.toString())));
            var items = new ArrayList<Map<String, Object>>(descriptors.size());
            for (int i = 0; i < descriptors.size(); i++) {
                var pkg = rows.get(i);
                String identity = pkg.get("info_hash") instanceof String s ? s : null;
                String expected = pkg.get("sha256") instanceof String s ? s
                        : identity == null ? null : (String) CatalogPresentation.object(known, identity).get("sha256");
                var item = new LinkedHashMap<String, Object>();
                item.put("descriptor", descriptors.get(i));
                item.put("file", pkg.get("file"));
                item.put("info_hash", identity);
                item.put("sha256", expected);
                item.put("size_bytes", pkg.get("size_bytes"));
                items.add(item);
            }
            var payload = new LinkedHashMap<String, Object>();
            String rootId = ExecutionRouter.readRootId(root);
            if (rootId != null) payload.put("expected_root_id", rootId);
            payload.put("items", items);
            var remote = new LinkedHashMap<>(router.executeRemote(exec, "package.verify_hashes", payload, Duration.ofMinutes(30), null));
            remote.put("execution_location", exec.locationLabel());
            return remote;
        }
        var results = new ArrayList<Map<String, Object>>(descriptors.size());
        long startNanos = System.nanoTime();
        for (String descriptor : descriptors) {
            var res = new LinkedHashMap<>(verify(root, descriptor, ExecutionConfig.local()));
            res.put("descriptor", descriptor);
            results.add(res);
        }
        return Map.of(
                "results", results,
                "elapsed_ms", Math.max(1L, (System.nanoTime() - startNanos) / 1_000_000L),
                "execution_location", ExecutionConfig.MODE_LOCAL);
    }
    private static boolean sameFile(Path root, String file, List<Number> before) throws IOException {
        try { return before.equals(LocalFileEvidence.stamp(LocalFileEvidence.readable(root, file))); }
        catch (NoSuchFileException removed) { return false; }
    }
}
