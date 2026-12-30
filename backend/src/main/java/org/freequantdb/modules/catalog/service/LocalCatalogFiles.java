package org.freequantdb.modules.catalog.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.*;

import static org.freequantdb.modules.catalog.service.CatalogPresentation.object;

/** Read currently visible descriptor files; an interrupted catalog transaction never produces a mixed reply. */
@Service
public class LocalCatalogFiles {
    private static final String CHANGING = "磁力目录正在更新，请稍后刷新。";
    private final ObjectReader reader;
    private final CatalogSyncPolicy policy;
    private final AsyncOperations jobs;

    public LocalCatalogFiles(ObjectMapper json, CatalogSyncPolicy policy, AsyncOperations jobs) {
        this.reader = json.readerFor(new TypeReference<Map<String, Object>>() {})
                .with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION).with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        this.policy = policy;
        this.jobs = jobs;
    }

    @SdkOperation("catalog.read_index")
    public CompletableFuture<Map<String,Object>> readIndex(Map<String, Object> args) {
        return readStable(args, root -> index(root, indexPath((String) args.get("scope")), (String) args.get("primary")));
    }

    @SdkOperation("catalog.read_indexes")
    public CompletableFuture<Map<String,Object>> readIndexes(Map<String, Object> args) {
        return readStable(args, root -> indexes(root, (String) args.get("primary"), new ArrayList<>()));
    }

    @SdkOperation("catalog.read_range")
    public CompletableFuture<Map<String,Object>> readRange(Map<String, Object> args) {
        return readStable(args, root -> range(root, (String) args.get("scope"), (String) args.get("primary"), args));
    }

    @SdkOperation("catalog.read_package")
    public CompletableFuture<Map<String,Object>> readPackage(Map<String, Object> args) {
        return readStable(args, root -> visiblePackage(root, (String) args.get("path")));
    }

    @SdkOperation("catalog.read_source")
    public CompletableFuture<Map<String,Object>> readSource(Map<String, Object> args) {
        return readStable(args, root -> source(root, indexPath((String) args.get("scope"))));
    }

    @SdkOperation("catalog.read_scope")
    public CompletableFuture<Map<String,Object>> readScope(Map<String, Object> args) {
        return readStable(args, root -> queryIndex(root, (String) args.get("primary"), args));
    }

    @SdkOperation("catalog.component_record")
    public CompletableFuture<Map<String,Object>> componentRecord(Map<String, Object> args) {
        return readStable(args, root -> records(root).get((String) args.get("path")));
    }

    @FunctionalInterface
    private interface Read { Object apply(Path root) throws IOException; }

    private CompletableFuture<Map<String,Object>> readStable(Map<String,Object> args, Read read) {
        return jobs.submit(() -> {
            try {
                Path root = Path.of((String) args.get("root")).toAbsolutePath().normalize();
                var before = stamp(root);
                Object answer = read.apply(root);
                if (!Objects.equals(before, stamp(root))) throw new IllegalArgumentException(CHANGING);
                return Collections.singletonMap("value", answer);
            } catch (IOException e) {
                throw new UncheckedIOException(e.getMessage(), e);
            }
        });
    }

    /**
     * Recursively discover all dataset scopes (relative paths containing a valid dataset
     * {@code index.json}) at or beneath {@code prefix}, respecting
     * {@link CatalogManifest#MAX_SCOPE_DEPTH} and never following symbolic links.
     * Distinguishes dataset directories from archive partition directories by actual
     * Catalog structure rather than skipping numeric directory names.
     */
    public List<String> descendantScopes(Path root, String prefix) throws IOException {
        String baseScope = CatalogManifest.validateScope(prefix);
        Path base = LocalFileEvidence.checked(root, "catalog/" + baseScope);
        if (!Files.isDirectory(base, LinkOption.NOFOLLOW_LINKS)) return List.of();
        var found = new ArrayList<String>();
        int startDepth = baseScope.split("/", -1).length;
        collectScopes(root, base, baseScope, startDepth, found);
        Collections.sort(found);
        return List.copyOf(found);
    }

    private void collectScopes(Path root, Path dir, String currentScope, int depth, List<String> out) throws IOException {
        Path idx = dir.resolve("index.json");
        if (Files.isRegularFile(idx, LinkOption.NOFOLLOW_LINKS) && isValidDatasetIndex(root, currentScope)) {
            out.add(currentScope);
        }
        if (depth >= CatalogManifest.MAX_SCOPE_DEPTH) return;
        try (var stream = Files.list(dir)) {
            for (Path entry : stream.toList()) {
                if (!Files.isDirectory(entry, LinkOption.NOFOLLOW_LINKS)) continue;
                String name = entry.getFileName().toString();
                String nextScope = currentScope + "/" + name;
                try {
                    CatalogManifest.validateScope(nextScope);
                } catch (IllegalArgumentException ignored) {
                    continue;
                }
                LocalFileEvidence.checked(root, "catalog/" + nextScope);
                collectScopes(root, entry, nextScope, depth + 1, out);
            }
        }
    }

    private boolean isValidDatasetIndex(Path root, String scope) {
        try {
            rawIndex(root, indexPath(scope));
            return true;
        } catch (IOException | IllegalArgumentException invalid) {
            return false;
        }
    }

    public boolean hasIndex(Path root, String scope, String primary) throws IOException {
        return index(root,indexPath(scope),primary) != null;
    }

    public Map<String,Object> queryIndex(Path root,String primary,Map<String,Object> args) throws IOException {
        String scope = CatalogManifest.scopeOf(args);
        if (scope == null || scope.isBlank()) {
            throw new IllegalArgumentException("请指定完整的数据集 scope。");
        }
        var row = index(root, indexPath(scope), primary);
        if (row == null) throw new IllegalArgumentException("数据集目录中没有 " + scope);
        return row;
    }

    private record Stamp(Object identity, Object modified, Object changed) {}

    public static Object stamp(Path root) throws IOException {
        Path state = root.resolve(".state/catalog");
        if (Files.exists(state.resolve("transaction.json"))) throw new IllegalArgumentException(CHANGING);
        try {
            var attr = Files.readAttributes(state, BasicFileAttributes.class);
            Object change = null;
            if (state.getFileSystem().supportedFileAttributeViews().contains("unix"))
                change = Files.getAttribute(state, "unix:ctime");
            return new Stamp(attr.fileKey(), attr.lastModifiedTime(), change);
        } catch (NoSuchFileException missing) {
            return null;
        }
    }

    public static String indexPath(String scope) { return CatalogManifest.validateScope(scope) + "/index.json"; }

    public static String scopeOf(String path) {
        return CatalogManifest.scopeOfPackage(path);
    }

    public Map<String, Object> read(Path root, String name) throws IOException {
        var file = LocalFileEvidence.checked(root, name);
        if (Files.size(file) > MirrorCatalog.MAX_CATALOG)
            throw new IllegalArgumentException("Catalog descriptor exceeds the supported size");
        try (var in = Files.newInputStream(file, LinkOption.NOFOLLOW_LINKS)) {
            Map<String, Object> result = reader.readValue(in);
            if (result == null) throw new IOException("JSON must contain an object: " + name);
            return result;
        }
    }

    public Map<String,Object> decode(byte[] bytes) throws IOException {
        if (bytes == null || bytes.length > MirrorCatalog.MAX_CATALOG)
            throw new IllegalArgumentException("Missing or oversized catalog descriptor");
        Map<String,Object> value;
        try { value = reader.readValue(bytes); }
        catch (com.fasterxml.jackson.core.JsonParseException malformed) {
            if (malformed.getOriginalMessage().startsWith("Duplicate field "))
                throw new IOException("Duplicate JSON key " + malformed.getOriginalMessage().substring("Duplicate field ".length()), malformed);
            throw malformed;
        }
        if (value == null) throw new IOException("JSON must contain an object");
        return value;
    }

    private Map<String, Object> optional(Path root, String name) throws IOException {
        try { return read(root, name); }
        catch (NoSuchFileException missing) { return null; }
    }

    public Map<String, Object> declaration(Path root, String scope) throws IOException {
        try { return rawIndex(root, indexPath(scope)); }
        catch (NoSuchFileException absent) { return null; }
    }

    public Map<String, Object> rawIndex(Path root, String path) throws IOException {
        var raw = read(root, "catalog/" + path);
        var result = new LinkedHashMap<>(CatalogManifest.dataset(path, raw));
        result.putAll(raw);
        result.remove("labels");
        return result;
    }

    private List<Map<String, Object>> label(Path root, List<Map<String, Object>> rows, String primary) throws IOException {
        return label(root, rows, primary, false);
    }

    public List<Map<String, Object>> label(Path root, List<Map<String, Object>> rows, String primary,
                                            boolean showSource) throws IOException {
        if (rows.isEmpty()) return rows;
        var synced = records(root);
        var locals = new ArrayList<Map<String, Object>>();
        var labels = new HashMap<String, Object>();
        for (var row : rows) {
            String path = (String) row.get("path");
            var record = object(synced, path);
            if (record.get("catalog_labels") instanceof Map<?, ?> seen) {
                var normalized = CatalogManifest.resolveStoredLabels(seen);
                if (!normalized.isEmpty()) {
                    labels.put(path, normalized);
                } else if (record.get("source") == null || Objects.equals(primary, record.get("source"))) {
                    locals.add(row);
                }
            } else if (record.get("source") == null || Objects.equals(primary, record.get("source"))) {
                locals.add(row);
            }
        }
        if (!locals.isEmpty()) {
            var defaults = optional(root, "catalog/labels.json");
            if (defaults != null) {
                CatalogManifest.labels(defaults);
                labels.putAll(policy.labels(locals, defaults));
            }
        }
        var result = new ArrayList<Map<String,Object>>(rows.size());
        for (var row : rows) {
            String path = (String)row.get("path");
            var translated = object(labels, path);
            var owner = showSource ? source(root, path, synced) : null;
            if (translated.isEmpty() && owner == null) {
                result.add(row);
                continue;
            }
            var view = new LinkedHashMap<>(row);
            if (!translated.isEmpty()) view.put("labels", translated);
            if (owner != null) view.put("subscription_source", owner);
            result.add(view);
        }
        return result;
    }

    public Map<String, Object> records(Path root) throws IOException {
        var records = optional(root, ".state/catalog/sync.json");
        return records == null ? Map.of() : object(records, "files");
    }

    public String source(Path root, String path) throws IOException {
        return source(root, path, records(root));
    }

    private static String source(Path root, String path, Map<String,Object> synced) throws IOException {
        var record = object(synced, path);
        if (record.get("source") == null) return null;
        try {
            var current = HexFormat.of().formatHex(FileOperations.digest(LocalFileEvidence.checked(root, "catalog/" + path)));
            return current.equals(record.get("digest")) ? (String) record.get("source") : null;
        } catch (NoSuchFileException missing) {
            return null;
        }
    }

    private Map<String, Object> index(Path root, String path, String primary) throws IOException {
        try { return label(root, List.of(rawIndex(root, path)), primary).get(0); }
        catch (NoSuchFileException missing) { return null; }
    }

    public List<Map<String, Object>> indexes(Path root, String primary, List<Map<String, Object>> issues) throws IOException {
        return indexes(root, paths(root, null, "index.json"), primary, issues);
    }

    List<Map<String, Object>> indexes(Path root, List<String> paths, String primary,
                                      List<Map<String, Object>> issues) throws IOException {
        var all = new ArrayList<Map<String, Object>>();
        for (String path : paths) {
            if (path.equals("index.json")) continue;
            try { all.add(rawIndex(root, path)); }
            catch (IOException | IllegalArgumentException e) { issues.add(issue(path, "dataset_descriptor", e)); }
        }
        return label(root, all, primary);
    }

    public static Map<String, Object> issue(String path, String code, Exception e) {
        var issue = new LinkedHashMap<String, Object>();
        issue.put("path", path);
        issue.put("code", code);
        issue.put("message", path + ": " + e.getMessage());
        issue.put("expected", null);
        issue.put("observed", null);
        return issue;
    }

    public static List<String> paths(Path root, String scope, String suffix) throws IOException {
        Path catalog = LocalFileEvidence.checked(root, "catalog");
        String validScope = scope == null ? null : CatalogManifest.validateScope(scope);
        Path base = validScope == null ? catalog : LocalFileEvidence.checked(root, "catalog/" + validScope);
        if (Files.notExists(base)) return List.of();
        try (var files = Files.walk(base)) {
            return files.filter(p -> suffix.equals("index.json") ? p.getFileName().toString().equals(suffix)
                            : p.getFileName().toString().endsWith(suffix))
                    .map(p -> catalog.relativize(p).toString().replace(java.io.File.separatorChar, '/'))
                    .filter(rel -> {
                        if (validScope == null || !suffix.equals(".parquet.json")) return true;
                        try {
                            if (!validScope.equals(CatalogManifest.scopeOfPackage(rel))) return false;
                            // Ensure no intermediate archive directory between validScope and the package
                            // declares its own dataset index.json (child dataset boundary).
                            String tail = rel.substring(validScope.length() + 1);
                            int slash = tail.indexOf('/');
                            while (slash > 0) {
                                String childDir = validScope + "/" + tail.substring(0, slash);
                                if (Files.isRegularFile(catalog.resolve(childDir + "/index.json"), LinkOption.NOFOLLOW_LINKS)) {
                                    return false;
                                }
                                slash = tail.indexOf('/', slash + 1);
                            }
                            return true;
                        } catch (IllegalArgumentException invalid) {
                            return false;
                        }
                    })
                    .sorted().toList();
        }
    }

    public Map<String, Object> packageFile(Path root, String path) throws IOException {
        var raw = read(root, "catalog/" + path);
        var result = new LinkedHashMap<String, Object>();
        result.put("magnet", null);
        result.putAll(raw);
        result.putAll(CatalogManifest.parsePackage(Map.of("path", path, "payload", raw, "strict", false, "required", false)));
        return result;
    }

    public Map<String, Object> visiblePackage(Path root, String path) throws IOException {
        try {
            rawIndex(root, indexPath(scopeOf(path)));
            return packageFile(root, path);
        } catch (NoSuchFileException absent) {
            throw new IllegalArgumentException("No visible catalog package: " + path);
        }
    }

    public List<Object> range(Path root, String scope, String primary, Map<String, Object> args) throws IOException {
        var index = index(root, indexPath(scope), primary);
        var packages = new ArrayList<Map<String, Object>>();
        String latest = null;
        if (index != null) {
            var options = new HashMap<>(args);
            options.put("index", index);
            options.put("paths", paths(root, scope, ".parquet.json"));
            var plan = CatalogManifest.map(policy.catalogRange(options));
            latest = (String) plan.get("latest");
            for (Object path : (List<?>) plan.get("paths")) {
                try {
                    var row = packageFile(root, (String) path);
                    packages.add(row);
                    latest = CatalogPresentation.max(latest, Collections.max(object(row, "daily_rows").keySet()));
                } catch (NoSuchFileException removed) { /* Concurrent manual edits are picked up on the next read. */ }
            }
            for (Object item : (List<?>) plan.get("outside")) {
                var candidate = (List<?>) item;
                if (latest.compareTo((String) plan.get("target")) >= 0 || latest.compareTo((String) candidate.get(0)) >= 0) break;
                try {
                    var row = packageFile(root, (String) candidate.get(1));
                    latest = CatalogPresentation.max(latest, Collections.max(object(row, "daily_rows").keySet()));
                } catch (NoSuchFileException removed) { /* See above. */ }
            }
        }
        return Arrays.asList(index, packages, latest == null || latest.isEmpty() ? null : latest);
    }

    /**
     * Find the closest positive archive days strictly before {@code startCal} and strictly after
     * {@code endCal} by walking the scope's package descriptors across weekend, holiday, month,
     * and year boundaries. Never assumes a fixed +1 calendar day offset.
     */
    public Map<String, String> neighborArchiveDays(
            Path root, String scope, String primary, String startCal, String endCal)
            throws IOException {
        var result = new LinkedHashMap<String, String>();
        var allPaths = paths(root, scope, ".parquet.json");
        if (allPaths.isEmpty()) return result;
        String prev = null;
        String next = null;
        // Walk sorted descriptor paths; stop early when next is resolved.
        // Package natural periods are disjoint and ordered by path.
        var periodEntries = new ArrayList<Map.Entry<String, String>>(allPaths.size());
        for (String p : allPaths) {
            String period = p.substring(p.lastIndexOf('/') + 1, p.length() - 13);
            var b = CatalogManifest.bounds(period);
            periodEntries.add(Map.entry(b.start() + ".." + b.end(), p));
        }
        periodEntries.sort(Map.Entry.comparingByKey());
        if (startCal != null) {
            for (int i = periodEntries.size() - 1; i >= 0; i--) {
                var bounds = periodEntries.get(i).getKey().split("\\.\\.");
                if (bounds[0].compareTo(startCal) >= 0) continue;
                try {
                    var pkg = packageFile(root, periodEntries.get(i).getValue());
                    var daily = object(pkg, "daily_rows");
                    for (var e : daily.entrySet()) {
                        if (((Number) e.getValue()).longValue() > 0
                                && e.getKey().compareTo(startCal) < 0
                                && (prev == null || e.getKey().compareTo(prev) > 0)) {
                            prev = e.getKey();
                        }
                    }
                    if (prev != null) break;
                } catch (NoSuchFileException | IllegalArgumentException ignored) { /* Skip concurrently removed/invalid. */ }
            }
        }
        if (endCal != null) {
            for (var entry : periodEntries) {
                var bounds = entry.getKey().split("\\.\\.");
                if (bounds[1].compareTo(endCal) <= 0) continue;
                try {
                    var pkg = packageFile(root, entry.getValue());
                    var daily = object(pkg, "daily_rows");
                    for (var e : daily.entrySet()) {
                        if (((Number) e.getValue()).longValue() > 0
                                && e.getKey().compareTo(endCal) > 0
                                && (next == null || e.getKey().compareTo(next) < 0)) {
                            next = e.getKey();
                        }
                    }
                    if (next != null) break;
                } catch (NoSuchFileException | IllegalArgumentException ignored) { /* Skip concurrently removed/invalid. */ }
            }
        }
        if (prev != null) result.put("prev", prev);
        if (next != null) result.put("next", next);
        return result;
    }
}
