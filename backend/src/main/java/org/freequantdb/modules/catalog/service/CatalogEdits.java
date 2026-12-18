package org.freequantdb.modules.catalog.service;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.network.NetworkProfiles;
import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.publication.service.PublicationPolicy;
import org.freequantdb.modules.storage.model.LocalFileEvidence;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.*;
import java.util.*;

import static org.freequantdb.modules.catalog.service.CatalogPresentation.object;

/** Authored dataset and package catalog commits run under the same lock as mirror synchronization. */
@Service
public class CatalogEdits implements ManagementDomain {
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

    @Override public Set<String> operations() { return Set.of("catalog.write_index", "catalog.write_package", "catalog.write_publication", "catalog.import_files"); }

    @Override public Object handle(String op, Map<String,Object> args) {
        return jobs.submit(() -> {
            try {
                Path root = Path.of((String)args.get("root")).toAbsolutePath().normalize();
                try (var ignored = transactions.lock(root)) {
                    if (op.equals("catalog.import_files")) {
                        var paths = importFiles(root, Path.of((String)args.get("source")).toAbsolutePath().normalize(),
                                (String)args.get("relative"));
                        var request = new HashMap<>(args);
                        request.put("changed",paths);
                        var result = new LinkedHashMap<>(scans.scanUnderLock(request));
                        result.put("imported",paths);
                        return Map.of("value",result);
                    }
                    write(op, root, args);
                    return Map.of("done", true);
                }
            } catch (IOException e) { throw new UncheckedIOException(e.getMessage(), e); }
        });
    }

    /** Preserve the upstream bytes and update ownership in one journal. */
    public void replaceComponent(Path root, String name, byte[] payload, String source) throws IOException {
        try (var ignored = transactions.lock(root)) { replaceUnderLock(root, name, payload, source); }
    }

    private void replaceUnderLock(Path root, String name, byte[] payload, String source) throws IOException {
        var data = files.decode(payload);
        if ("labels.json".equals(name)) CatalogManifest.labels(data);
        else if ("easytier.json".equals(name)) network.handle("network.public_config", Map.of("config", data));
        else throw new IllegalArgumentException("Invalid editable catalog component: " + name);
        var previous = files.records(root);
        var facts = new HashMap<String,Object>();
        facts.put("records", previous);
        facts.put("path", name);
        facts.put("source", source);
        var records = CatalogManifest.map(mirrors.handle("catalog.manual_root", facts));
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
                try (var files = Files.walk(input)) {
                    var base = input;
                    files.filter(p -> p.getFileName().toString().equals("index.json") || p.getFileName().toString().endsWith(".parquet.json"))
                            .forEach(p -> paths.put(base.relativize(p).toString().replace(java.io.File.separatorChar, '/'), p));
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
        for (int length = 5; length <= 7 && length <= input.getNameCount(); length++) {
            String name = input.subpath(input.getNameCount() - length, input.getNameCount()).toString().replace(java.io.File.separatorChar, '/');
            Map<String,Object> desc;
            try { desc = validate(name, bytes); }
            catch (IOException | IllegalArgumentException invalid) { continue; }
            var paths = new LinkedHashMap<String,Path>();
            paths.put(name, input);
            if (!name.endsWith("/index.json")) {
                String index = LocalCatalogFiles.indexPath((String)desc.get("scope"));
                Path base = input;
                for (int n = 0; n < length; n++) base = base.getParent();
                Path candidate = LocalFileEvidence.checked(base, index);
                if (Files.isRegularFile(candidate) && !Files.isRegularFile(LocalFileEvidence.checked(root,"catalog/" + index)))
                    paths.put(index,candidate);
            }
            return new Inputs(null,paths);
        }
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
                translations = CatalogManifest.map(mirrors.handle("catalog.labels", Map.of("indexes",indexes,"defaults",defaults)));
            } catch (NoSuchFileException noTranslations) { /* Labels are optional. */ }
            catch (IllegalArgumentException | IOException invalid) { throw new IOException("labels.json: " + invalid.getMessage(), invalid); }
        }
        for (var index : indexes) {
            String name = (String)index.get("path");
            details.get(name).put("catalog_labels", incoming.directory() == null ? null : translations.getOrDefault(name,Map.of()));
        }
        var before = files.records(root);
        var records = CatalogManifest.map(selection.handle("catalog.manual", Map.of("records",before,
                "descriptors",List.copyOf(details.values()))));
        transactions.apply(root, changes, before.equals(records) ? null : records);
        return paths.keySet().stream().sorted().toList();
    }

    public void write(String op, Path root, Map<String,Object> args) throws IOException {
        String scope = (String) args.get("scope"), index = LocalCatalogFiles.indexPath(scope);
        var docs = new LinkedHashMap<String,Map<String,Object>>();
        if ("catalog.write_index".equals(op)) docs.put(index, object(args, "index"));
        else {
            if ("catalog.write_publication".equals(op)) {
                Map<String,Object> previous;
                try { previous = files.rawIndex(root, index); }
                catch (NoSuchFileException missing) { previous = Map.of(); }
                docs.put(index, CatalogManifest.map(selection.handle("catalog.publication_index", Map.of(
                        "dataset", scope.substring(0, scope.lastIndexOf('/')), "previous", previous, "proposal", object(args,"index")))));
            } else if (!Files.isRegularFile(LocalFileEvidence.checked(root, "catalog/" + index))) {
                throw new IllegalArgumentException("A dataset index is required before writing its package");
            }
            docs.put(CatalogManifest.filePath(scope, args.get("period")) + ".json", object(args, "package"));
        }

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
        var records = CatalogManifest.map(selection.handle("catalog.manual", Map.of("records", previous,
                "descriptors", docs.keySet().stream().map(name -> Map.of("path", name)).toList())));
        transactions.apply(root, changes, previous.equals(records) ? null : records);
    }
}
