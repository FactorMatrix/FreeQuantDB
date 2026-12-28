package org.freequantdb.modules.publication.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.modules.catalog.service.PublicationPolicy;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.modules.storage.service.SnapshotFiles;
import org.freequantdb.infrastructure.metainfo.TorrentValidation;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.model.InventoryRevisions;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.catalog.service.ScopeBounds;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.api.InventoryReadApi;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.*;
import java.util.*;

import static org.freequantdb.modules.catalog.service.CatalogPresentation.object;
import static org.freequantdb.modules.catalog.service.CatalogPresentation.objects;

@Service
public class PublicationMirror {
    private final ObjectMapper json;
    private final LocalCatalogFiles files;
    private final InventoryReadApi inventory;
    private final DatasetRegistryApi registry;
    private final PublicationPolicy policy;
    private final PublicationExport export;
    private final TorrentValidation torrents;
    private final AsyncOperations jobs;

    public PublicationMirror(ObjectMapper json, LocalCatalogFiles files, InventoryReadApi inventory,
                             DatasetRegistryApi registry, PublicationPolicy policy, PublicationExport export,
                             TorrentValidation torrents, AsyncOperations jobs) {
        this.json = json;
        this.files = files;
        this.inventory = inventory;
        this.registry = registry;
        this.policy = policy;
        this.export = export;
        this.torrents = torrents;
        this.jobs = jobs;
    }

    @SdkOperation("publication.export_mirror")
    public CompletableFuture<Map<String,Object>> exportMirror(Map<String,Object> args) {
        return jobs.io(() -> Map.of("value", write(args)));
    }

    private record Candidate(Map<String,Object> entry, Map<String,Object> registered, String scope, String id,
                             String period, boolean sparse) {}
    private static String periodOf(Document doc) {
        String path = doc.packagePath();
        return path.substring(path.lastIndexOf('/') + 1, path.length() - ".parquet.json".length());
    }

    private record Document(String packagePath, String indexPath, Map<String,Object> payload) {}

    private Map<String,Object> write(Map<String,Object> args) throws IOException {
        if (!(args.get("dry_run") instanceof Boolean dry)) throw new IllegalArgumentException("dry_run must be boolean");
        Path root = Path.of((String) args.get("root")).toRealPath();
        Path output = Path.of((String) args.get("output")).toAbsolutePath().normalize();
        if (output.equals(root.resolve("catalog"))) throw new IllegalArgumentException("Export to a separate directory");
        var bounds = (ScopeBounds.Bounds) policy.publicationBounds(args);
        var filters = new HashMap<>(args);
        filters.put("first", bounds.first());
        filters.put("last", bounds.last());
        filters.put("path", LocalFileEvidence.checked(root, ".state/state/index.sqlite3").toString());
        var rawIndexes = new TreeMap<String,Object>();
        for (String name : LocalCatalogFiles.paths(root, null, "index.json")) {
            if (name.equals("index.json")) continue;
            var raw = files.read(root, "catalog/" + name);
            var index = CatalogManifest.dataset(name, raw);
            String scope = (String) index.get("scope");
            if (args.get("scope") instanceof String reqScope && !reqScope.isEmpty()
                    && !reqScope.equals(scope) && !scope.startsWith(reqScope + "/")) continue;
            if (args.get("dataset") instanceof String d && !d.isEmpty()
                    && !d.equals(scope) && !scope.startsWith(d + "/")) continue;
            rawIndexes.put(name, raw);
        }

        Map<List<String>,String> heads = new HashMap<>();
        var candidates = new ArrayList<Candidate>();
        for (var raw : rows(inventory.inventoryActive(filters))) {
            Map<String,Object> e = json.readValue((String) raw.get("body"), new TypeReference<>() {});
            String scope = CatalogManifest.requireScope(e);
            String period = (String) e.get("period"), id = (String) e.get("info_hash");
            heads.put(List.of(scope, period), id);
            candidates.add(new Candidate(e, raw, scope, id, period, Integer.valueOf(2).equals(e.get("schema_version"))));
        }
        var verified = new ArrayList<Map<String,Object>>();
        var packages = new HashMap<String,Document>();
        var recipes = new HashMap<String,Object>();
        var schemas = new HashMap<String,Map<String,Object>>();
        var childDigests = new HashMap<String,NavigableMap<String,Object>>();
        for (Candidate c : candidates) {
            var e = c.entry();
            var selector = new LinkedHashMap<String,Object>();
            selector.put("period", c.period());
            selector.put("sparse", c.sparse());
            var days = PublicationPolicy.<String>list(e, "trading_days");
            selector.put("months", args.get("month") == null ? List.of() :
                    days.stream().map(d -> Integer.valueOf(d.substring(5, 7))).distinct().toList());
            selector.put("verified", "full".equals(c.registered().get("verification")));
            filters.put("entries", List.of(selector));
            if (selected(filters).isEmpty()) continue;
            String index = LocalCatalogFiles.indexPath(c.scope()), name = CatalogManifest.filePath(c.scope(), c.period()) + ".json";
            if (!rawIndexes.containsKey(index) || !Files.isRegularFile(LocalFileEvidence.checked(root,"catalog/" + name))) continue;
            var raw = files.read(root, "catalog/" + name);
            var parsed = CatalogManifest.parsePackage(Map.of("path", name, "payload", raw, "required", false, "strict", true));
            selector.put("start", raw.get("start_date"));
            selector.put("end", raw.get("end_date"));
            selector.put("identity_matches", c.id().equals(parsed.get("info_hash")));
            if (InventoryRevisions.needsChildDigests((String) e.get("period_kind"), c.sparse())) {
                var source = object(e, "daily_sources");
                var span = CatalogManifest.bounds(c.period());
                var digests = childDigests.computeIfAbsent(c.scope(), ignored -> childDigests(filters, e));
                selector.put("stale", digests.subMap(span.start().toString(), true, span.end().toString(), true)
                        .entrySet().stream().anyMatch(day -> InventoryRevisions.changed(source, day.getKey(), day.getValue())));
            }
            if (selected(filters).isEmpty()) continue;
            var fact = new HashMap<String,Object>();
            fact.put("sparse", c.sparse());
            fact.put("days", days);
            fact.put("period", c.period());
            fact.put("end", e.get("end_date"));
            fact.put("sha256", e.get("sha256"));
            fact.put("raw", raw);
            fact.put("index", rawIndexes.get(index));
            Path content = SnapshotFiles.immutable(root, e);
            if (c.sparse()) {
                fact.put("expected", receipt(root, content, "authored").get("package"));
                fact.put("calendar", List.of());
            } else {
                var counts = receipt(root, content, "daily_rows");
                var expected = document(e);
                if ("day".equals(e.get("period_kind"))) expected.put("daily_rows", Map.of(e.get("start_date"), e.get("rows")));
                else if (!counts.isEmpty()) expected.put("daily_rows", counts.get("daily_rows"));
                var recipe = receipt(root, content, "rollup");
                if (!recipe.isEmpty()) CatalogManifest.rollup(c.period(), recipe.get("rollup"));
                int slash = c.scope().lastIndexOf('/');
                String parentId = slash > 0 ? c.scope().substring(0, slash) : c.scope();
                String variant = slash > 0 && slash < c.scope().length() - 1 ? c.scope().substring(slash + 1) : "";
                var schema = schemas.computeIfAbsent(c.scope(), ignored -> {
                    var direct = CatalogManifest.map(registry.registryDataset(Map.of("path", filters.get("path"), "id", c.scope())));
                    if (direct != null && !direct.isEmpty()) return direct;
                    return CatalogManifest.map(registry.registryDataset(Map.of("path", filters.get("path"), "id", parentId)));
                });
                if (schema == null || schema.isEmpty()) throw new IllegalArgumentException("Unregistered dataset scope: " + c.scope());
                fact.put("expected", expected);
                fact.put("recipe", recipe);
                fact.put("counts_sealed", counts.get("sealed"));
                fact.put("timezone", schema.get("timezone"));
                fact.put("calendar", object(schema, "calendars").getOrDefault(variant, List.of()));
                var parents = new HashMap<String,Object>();
                for (var input : objects(object(recipe, "rollup"), "inputs")) {
                    String p = (String) input.get("period");
                    parents.put(p, heads.getOrDefault(List.of(c.scope(), p), (String) input.get("info_hash")));
                }
                fact.put("heads", parents);
            }
            var proof = rows(export.exportProof(Map.of("entries", List.of(fact)))).get(0);
            if (proof.get("recipe") != null) recipes.put(c.id(), proof.get("recipe"));
            if (!proof.containsKey("package")) continue;
            var expected = object(proof, "package");
            var stamp = LocalFileEvidence.stamp(content);
            if (stamp == null || stamp.get(2).longValue() != ((Number)c.registered().get("size")).longValue()
                    || stamp.get(3).longValue() != ((Number)c.registered().get("mtime_ns")).longValue())
                throw new IllegalArgumentException("Published package needs verification: " + e.get("file"));
            if (c.sparse() && !HexFormat.of().formatHex(FileOperations.digest(content)).equals(expected.get("sha256")))
                throw new IllegalArgumentException("Published package hash changed: " + e.get("file"));
            TorrentValidation.checkCached(SnapshotFiles.metadata(root, e), c.id(), content.getFileName().toString(), e.get("size"));
            if (!stamp.equals(LocalFileEvidence.stamp(content))) throw new IOException("Published package changed during verification: " + e.get("file"));
            verified.add(Map.of("id", c.id(), "period", c.period()));
            packages.put(c.id(), new Document(name, index, expected));
        }
        var references = new TreeSet<String>();
        var publish = new TreeMap<String,Object>();
        for (Object id : (List<?>) policy.publicationVisible(Map.of("entries", verified, "recipes", recipes))) {
            var doc = packages.get(id);
            references.add(doc.indexPath());
            publish.put(doc.packagePath(), doc.payload());
        }
        // A verified archive supersedes its descendants in this snapshot only.
        // Keep local files and their original swarm identities available.
        var periods = new HashMap<String, Set<String>>();
        var visible = new ArrayList<Document>();
        for (var doc : packages.values()) {
            if (!publish.containsKey(doc.packagePath())) continue;
            visible.add(doc);
            periods.computeIfAbsent(doc.indexPath(), ignored -> new HashSet<>()).add(periodOf(doc));
        }
        for (var doc : visible) {
            var period = periodOf(doc);
            var active = periods.get(doc.indexPath());
            for (int length = 4; length < period.length(); length += 2) {
                String parent = period.substring(0, length);
                if (!active.contains(parent)) continue;
                String scope = LocalCatalogFiles.scopeOf(doc.packagePath());
                var archive = CatalogManifest.map(publish.get(CatalogManifest.filePath(scope, parent) + ".json"));
                var counts = object(archive, "daily_rows");
                for (var day : object(doc.payload(), "daily_rows").entrySet()) {
                    if (!(counts.get(day.getKey()) instanceof Number n)
                            || n.longValue() != ((Number) day.getValue()).longValue())
                        throw new IllegalArgumentException("Archive does not cover child: " + doc.packagePath());
                }
                publish.remove(doc.packagePath());
                break;
            }
        }
        var packageNames = List.copyOf(publish.keySet());
        var scopes = (Collection<?>) policy.publicationDocuments(Map.of("indexes", rawIndexes, "referenced", List.copyOf(references)));
        var indexes = scopes.stream().map(String.class::cast).sorted().toList();
        for (String index : indexes) {
            var dataset = new LinkedHashMap<>(CatalogManifest.map(rawIndexes.get(index)));
            var active = periods.getOrDefault(index, Set.of());
            var states = object(dataset, "period_states");
            if (!active.isEmpty() && !states.isEmpty()) {
                var remaining = new TreeMap<String,Object>();
                for (var state : states.entrySet()) {
                    String key = state.getKey();
                    boolean absorbed = false;
                    for (int length = 4; length <= key.length(); length += 2)
                        absorbed |= active.contains(key.substring(0, length));
                    if (!absorbed) remaining.put(key, state.getValue());
                }
                if (remaining.isEmpty()) dataset.remove("period_states");
                else dataset.put("period_states", remaining);
            }
            publish.put(index, dataset);
        }
        var labels = publishedLabels(root, indexes);
        if (!labels.isEmpty()) publish.put("labels.json", labels);
        var ordered = new LinkedHashMap<>(publish);
        ordered.put("index.json", Map.of("schema_version", 6, "datasets", indexes, "packages", packageNames));
        if (!dry) {
            var paths = new HashMap<String,Path>();
            for (String name : ordered.keySet()) paths.put(name, LocalFileEvidence.checked(output, name));
            for (var doc : ordered.entrySet())
                FileOperations.writeAtomic(paths.get(doc.getKey()), json.writerWithDefaultPrettyPrinter().writeValueAsBytes(doc.getValue()), false);
        }
        return Map.of("output_dir", output.toString(), "schema_version", 6, "magnet_only", true, "dry_run", dry,
                "entries", packageNames.size(), "datasets", indexes, "files", ordered.keySet().stream().map(k -> Map.of("path", k)).toList(),
                "external_publication", false);
    }

    /** Export only flat segment label keys referenced by the selected scopes. Never copy unrelated root files. */
    private Map<String, String> publishedLabels(Path root, List<String> indexes) throws IOException {
        Map<String, Object> dictionary;
        try { dictionary = files.read(root, "catalog/labels.json"); }
        catch (NoSuchFileException absent) { return Map.of(); }
        var flat = CatalogManifest.normalizeLabels(dictionary);
        var selected = new TreeMap<String, String>();
        for (String path : indexes) {
            String scope = path.substring(0, path.length() - "/index.json".length());
            for (String part : CatalogManifest.validateScope(scope).split("/", -1)) {
                if (flat.containsKey(part)) selected.put(part, flat.get(part));
            }
        }
        return selected;
    }

    private NavigableMap<String,Object> childDigests(Map<String,Object> settings, Map<String,Object> entry) {
        var query = new HashMap<String,Object>();
        query.put("path", settings.get("path"));
        query.put("scope", CatalogManifest.requireScope(entry));
        query.put("latest", true);
        var days = new TreeMap<String,Object>();
        for (var child : rows(inventory.inventoryEntries(query))) {
            if (!"day".equals(child.get("period_kind")) || Integer.valueOf(2).equals(child.get("schema_version"))) continue;
            String day = (String) child.get("trading_date");
            days.put(day, object(child, "daily_sources").get(day));
        }
        return days;
    }

    private List<?> selected(Map<String,Object> filters) { return (List<?>) export.exportCandidates(filters); }

    public Map<String,Object> receipt(Path root, Path file, String name) throws IOException {
        try {
            String path = root.relativize(file.resolveSibling(name + ".json")).toString().replace(java.io.File.separatorChar, '/');
            return files.read(root, path);
        } catch (NoSuchFileException absent) { return Map.of(); }
    }

    Map<String,Object> document(Map<String,Object> e) {
        var doc = new LinkedHashMap<String,Object>();
        var range = CatalogManifest.bounds(e.get("period"));
        doc.put("start_date", range.start().toString());
        doc.put("end_date", range.end().toString());
        doc.put("rows", e.get("rows"));
        var symbols = PublicationPolicy.list(e, "symbols");
        if (!symbols.isEmpty()) doc.put("instruments", symbols.size());
        doc.put("data_days", PublicationPolicy.list(e, "trading_days").size());
        doc.put("size_bytes", e.get("size"));
        String name = Path.of((String)e.get("file")).getFileName().toString();
        Object magnet = e.get("magnet");
        doc.put("magnet", magnet == null || magnet.equals("") ? torrents.torrentMakeMagnet(Map.of("identity", e.get("info_hash"), "name", name, "trackers", List.of())) : magnet);
        doc.put("sha256", e.get("sha256"));
        return doc;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String,Object>> rows(Object value) { return (List<Map<String,Object>>) value; }
}
