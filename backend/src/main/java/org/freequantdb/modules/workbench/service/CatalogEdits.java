package org.freequantdb.modules.workbench.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.modules.catalog.service.CatalogSelection;
import org.freequantdb.modules.catalog.service.CatalogSyncPolicy;
import org.freequantdb.modules.catalog.service.CatalogTransactions;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.catalog.service.MirrorCatalog;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.network.NetworkProfiles;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.service.PublicationPolicy;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.*;
import java.util.*;

import static org.freequantdb.modules.catalog.service.CatalogPresentation.object;

/** Authored dataset and package catalog commits run under the same lock as mirror synchronization. */
@Service
public class CatalogEdits {
    private final ObjectMapper json;
    private final LocalCatalogFiles files;
    private final LocalCatalogScan scans;
    private final CatalogSelection selection;
    private final CatalogTransactions transactions;
    private final CatalogSyncPolicy mirrors;
    private final NetworkProfiles network;
    private final AsyncOperations jobs;

    public CatalogEdits(ObjectMapper json, LocalCatalogFiles files, CatalogSelection selection,
                        CatalogTransactions transactions, CatalogSyncPolicy mirrors, NetworkProfiles network, AsyncOperations jobs, LocalCatalogScan scans) {
        this.scans = scans;
        this.json = json;
        this.files = files;
        this.selection = selection;
        this.transactions = transactions;
        this.mirrors = mirrors;
        this.network = network;
        this.jobs = jobs;
    }

    @SdkOperation("catalog.write_index")
    public CompletableFuture<Map<String,Object>> writeIndex(Map<String,Object> args) {
        return edit(args, root -> {
            writeDocuments(root, Map.of(LocalCatalogFiles.indexPath((String)args.get("scope")), object(args,"index")));
            return Map.of("done",true);
        });
    }

    @SdkOperation("catalog.write_package")
    public CompletableFuture<Map<String,Object>> writePackage(Map<String,Object> args) {
        return edit(args, root -> {
            writePackage(root, (String)args.get("scope"), (String)args.get("period"), object(args,"package"));
            return Map.of("done",true);
        });
    }

    @SdkOperation("catalog.write_publication")
    public CompletableFuture<Map<String,Object>> writePublication(Map<String,Object> args) {
        return edit(args, root -> {
            writePublication(root, (String)args.get("scope"), (String)args.get("period"), object(args,"index"), object(args,"package"));
            return Map.of("done",true);
        });
    }

    @SdkOperation("catalog.import_files")
    public CompletableFuture<Map<String,Object>> catalogImportFiles(Map<String,Object> args) {
        return edit(args, root -> {
            var paths = importFiles(root, Path.of((String)args.get("source")).toAbsolutePath().normalize(),
                    (String)args.get("relative"));
            var request = new HashMap<>(args);
            request.put("changed",paths);
            var result = new LinkedHashMap<>(scans.scanUnderLock(request));
            result.put("imported",paths);
            return Map.of("value",result);
        });
    }

    @FunctionalInterface
    private interface Edit { Map<String,Object> apply(Path root) throws IOException; }

    private CompletableFuture<Map<String,Object>> edit(Map<String,Object> args, Edit edit) {
        return jobs.io(() -> {
            Path root = Path.of((String)args.get("root")).toAbsolutePath().normalize();
            try (var ignored = transactions.lock(root)) {
                return edit.apply(root);
            }
        });
    }

    /** Preserve the upstream bytes and update ownership in one journal. */
    public void replaceComponent(Path root, String name, byte[] payload, String source) throws IOException {
        try (var ignored = transactions.lock(root)) { replaceUnderLock(root, name, payload, source); }
    }

    private void replaceUnderLock(Path root, String name, byte[] payload, String source) throws IOException {
        var data = files.decode(payload);
        if ("labels.json".equals(name)) CatalogManifest.labels(data);
        else if ("easytier.json".equals(name)) network.networkPublicConfig(Map.of("config", data));
        else throw new IllegalArgumentException("Invalid editable catalog component: " + name);
        var previous = files.records(root);
        var records = mirrors.manualRoot(name, source, previous);
        Path target = LocalFileEvidence.checked(root, "catalog/" + name);
        boolean changed = Files.notExists(target) || !Arrays.equals(payload, Files.readAllBytes(target));
        transactions.apply(root, changed ? Map.of(name, payload) : Map.of(), previous.equals(records) ? null : records);
    }

    private record Inputs(Path directory, Map<String,Path> files) {}

    private static byte[] bytes(Path file) throws IOException {
        if (Files.size(file) > MirrorCatalog.MAX_CATALOG)
            throw new IllegalArgumentException("Catalog descriptor exceeds the supported size");
        return Files.readAllBytes(file);
    }

    private Map<String,Object> validate(String path, byte[] bytes) throws IOException {
        var raw = files.decode(bytes);
        if (path.endsWith("/index.json")) return CatalogManifest.dataset(path, raw);
        return CatalogManifest.parsePackage(Map.of("path", path, "payload", raw, "strict", true, "required", false));
    }

    private Inputs discover(Path root, Path input, String relative) throws IOException {
        if (Files.isDirectory(input)) {
            if (relative != null) throw new IllegalArgumentException("An explicit descriptor path requires a single local JSON file");
            if (Files.isDirectory(input.resolve("catalog"))) input = input.resolve("catalog").toRealPath();
            if (!Files.isRegularFile(input.resolve("index.json"))) {
                var paths = new TreeMap<String,Path>();
                try (var files = Files.walk(input, 16)) {
                    var entries = files.iterator();
                    for (int count = 0; entries.hasNext(); count++) {
                        if (count >= 100_000) throw new IOException("Catalog import exceeds 100000 entries");
                        Path file = entries.next();
                        if (Files.isSymbolicLink(file)) throw new IOException("Catalog import cannot follow symbolic links");
                        Path name = input.relativize(file);
                        if (Files.isDirectory(file)) {
                            if (name.getNameCount() >= 16) throw new IOException("Catalog import exceeds directory depth limit");
                            continue;
                        }
                        if (!Files.isRegularFile(file, java.nio.file.LinkOption.NOFOLLOW_LINKS)) continue;
                        String leaf = file.getFileName().toString();
                        if (leaf.equals("index.json") || leaf.endsWith(".parquet.json"))
                            paths.put(name.toString().replace(java.io.File.separatorChar, '/'), file);
                    }
                }
                return new Inputs(input, paths);
            }
            input = input.resolve("index.json");
        }
        if (relative != null) return new Inputs(null, Map.of(relative, input));
        String filename = input.getFileName().toString();
        if (Set.of("labels.json","easytier.json").contains(filename)) return new Inputs(null, Map.of(filename,input));
        byte[] bytes = bytes(input);
        if (filename.equals("index.json")) {
            var raw = files.decode(bytes);
            if (raw.containsKey("datasets")) {
                CatalogManifest.root(raw);
                var found = new LinkedHashMap<String,Path>();
                for (String group : List.of("datasets", "packages"))
                    for (String path : PublicationPolicy.<String>list(raw, group))
                        found.put(path, LocalFileEvidence.readable(input.getParent(), path));
                return new Inputs(input.getParent(), found);
            }
        }
        // Priority 1: match an already-imported dataset scope in the local catalog.
        // Priority 2: match an explicit catalog root marker (root index.json, labels.json, or "catalog" dir).
        // Priority 3: legacy 5..7 segment standalone descriptor with a sibling index.json.
        // Priority 4: any other valid descriptor path (fallback).
        int maxLen = Math.min(CatalogManifest.MAX_SCOPE_DEPTH + 3, input.getNameCount());
        Inputs markerMatch = null;
        Inputs legacyMatch = null;
        Inputs fallback = null;
        for (int length = 3; length <= maxLen; length++) {
            String name = input.subpath(input.getNameCount() - length, input.getNameCount()).toString().replace(java.io.File.separatorChar, '/');
            Map<String,Object> desc;
            try { desc = validate(name, bytes); }
            catch (IOException | IllegalArgumentException invalid) { continue; }
            var paths = new LinkedHashMap<String,Path>();
            paths.put(name, input);
            Path base = input;
            for (int n = 0; n < length; n++) base = base.getParent();
            boolean localExists = false;
            boolean sourceExists = false;
            if (!name.endsWith("/index.json")) {
                String index = LocalCatalogFiles.indexPath((String)desc.get("scope"));
                Path candidate = LocalFileEvidence.checked(base, index);
                localExists = Files.isRegularFile(LocalFileEvidence.checked(root,"catalog/" + index));
                sourceExists = Files.isRegularFile(candidate);
                if (sourceExists && !localExists) paths.put(index, candidate);
            } else {
                localExists = Files.isRegularFile(LocalFileEvidence.checked(root,"catalog/" + name));
                sourceExists = true;
            }
            if (localExists) return new Inputs(null, paths);
            if (base != null) {
                boolean isRootMarker = Files.isRegularFile(base.resolve("labels.json"))
                        || (base.getFileName() != null && "catalog".equals(base.getFileName().toString()));
                if (!isRootMarker && Files.isRegularFile(base.resolve("index.json"))) {
                    try {
                        isRootMarker = files.decode(bytes(base.resolve("index.json"))).containsKey("datasets");
                    } catch (IOException | IllegalArgumentException ignored) {}
                }
                if (isRootMarker && markerMatch == null) markerMatch = new Inputs(null, paths);
            }
            int legacyLen = name.endsWith("/index.json") ? 5
                    : (name.substring(name.lastIndexOf('/') + 1, name.length() - 13).length() == 4 ? 6 : 7);
            if (sourceExists && length == legacyLen && legacyMatch == null) legacyMatch = new Inputs(null, paths);
            if (fallback == null) fallback = new Inputs(null, paths);
        }
        if (markerMatch != null) return markerMatch;
        if (legacyMatch != null) return legacyMatch;
        if (fallback != null) return fallback;
        throw new IllegalArgumentException("Supply the canonical catalog-relative path for this descriptor");
    }

    private List<String> importFiles(Path root, Path input, String relative) throws IOException {
        var incoming = discover(root, input.toRealPath(), relative);
        var paths = incoming.files();
        if (paths.size() == 1) {
            String name = paths.keySet().iterator().next();
            if (Set.of("labels.json","easytier.json").contains(name)) {
                replaceUnderLock(root, name, bytes(paths.get(name)), null);
                return List.of(name);
            }
        }
        var indexes = new ArrayList<Map<String,Object>>();
        var details = new LinkedHashMap<String,Map<String,Object>>();
        var changes = new LinkedHashMap<String,byte[]>();
        for (var entry : paths.entrySet()) {
            String name = entry.getKey();
            Path source = incoming.directory() == null ? entry.getValue() : LocalFileEvidence.readable(incoming.directory(), name);
            var bytes = bytes(source);
            var info = validate(name, bytes);
            String parent = LocalCatalogFiles.indexPath((String)info.get("scope"));
            var row = new LinkedHashMap<String,Object>();
            row.put("path",name);
            if (name.equals(parent)) indexes.add(info);
            else {
                row.put("parent",parent);
                row.put("parent_visible", paths.containsKey(parent) || Files.isRegularFile(LocalFileEvidence.checked(root, "catalog/" + parent)));
            }
            details.put(name,row);
            Path visible = LocalFileEvidence.checked(root, "catalog/" + name);
            if (Files.notExists(visible) || !Arrays.equals(bytes, bytes(visible))) changes.put(name, bytes);
        }
        Map<String,Object> translations = Map.of();
        if (incoming.directory() != null) {
            try {
                var defaults = files.read(incoming.directory(), "labels.json");
                CatalogManifest.labels(defaults);
                translations = mirrors.labels(indexes, defaults);
            } catch (NoSuchFileException noTranslations) { /* Labels are optional. */ }
            catch (IllegalArgumentException | IOException invalid) { throw new IOException("labels.json: " + invalid.getMessage(), invalid); }
        }
        for (var index : indexes) {
            String name = (String)index.get("path");
            details.get(name).put("catalog_labels", incoming.directory() == null ? null : translations.getOrDefault(name,Map.of()));
        }
        var before = files.records(root);
        var records = CatalogManifest.map(selection.catalogManual(Map.of("records",before,
                "descriptors",List.copyOf(details.values()))));
        transactions.apply(root, changes, before.equals(records) ? null : records);
        return paths.keySet().stream().sorted().toList();
    }

    /** Caller holds the catalog transaction lock. */
    public void writePackage(Path root, String scope, String period, Map<String,Object> document) throws IOException {
        if (!Files.isRegularFile(LocalFileEvidence.checked(root, "catalog/" + LocalCatalogFiles.indexPath(scope))))
            throw new IllegalArgumentException("A dataset index is required before writing its package");
        writeDocuments(root, Map.of(CatalogManifest.filePath(scope,period) + ".json", document));
    }

    /** Merge the dataset declaration and receipt in one catalog transaction. */
    public void writePublication(Path root, String scope, String period, Map<String,Object> proposal,
                                 Map<String,Object> document) throws IOException {
        String index = LocalCatalogFiles.indexPath(scope);
        Map<String,Object> previous;
        try { previous = files.rawIndex(root, index); }
        catch (NoSuchFileException missing) { previous = Map.of(); }
        var merged = CatalogManifest.map(selection.publicationIndex(Map.of(
                "dataset", scope, "previous", previous, "proposal", proposal)));
        writeDocuments(root, Map.of(index, merged, CatalogManifest.filePath(scope,period) + ".json", document));
    }

    private void writeDocuments(Path root, Map<String,Map<String,Object>> docs) throws IOException {
        var changes = new LinkedHashMap<String,byte[]>();
        for (var entry : docs.entrySet()) {
            String path = entry.getKey();
            var document = entry.getValue();
            if (path.endsWith("/index.json")) CatalogManifest.dataset(path, document);
            else CatalogManifest.parsePackage(Map.of("path", path, "payload", document, "strict", true, "required", false));
            byte[] bytes = json.writerWithDefaultPrettyPrinter().writeValueAsBytes(document);
            var target = LocalFileEvidence.checked(root, "catalog/" + path);
            if (Files.notExists(target) || !Arrays.equals(bytes, Files.readAllBytes(target))) changes.put(path, bytes);
        }
        var previous = files.records(root);
        var records = CatalogManifest.map(selection.catalogManual(Map.of("records", previous,
                "descriptors", docs.keySet().stream().map(name -> Map.of("path", name)).toList())));
        transactions.apply(root, changes, previous.equals(records) ? null : records);
    }
}
