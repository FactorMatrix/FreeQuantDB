package org.freequantdb.modules.workbench.service;

import org.freequantdb.modules.catalog.service.CatalogArchive;
import org.freequantdb.modules.catalog.service.CatalogSyncPolicy;
import org.freequantdb.modules.catalog.service.CatalogTransactions;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.catalog.service.MirrorCatalog;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.network.NetworkProfiles;
import org.freequantdb.infrastructure.sqlite.RootFileLock;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.CatalogLocation;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.service.PublicationPolicy;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.*;
import java.security.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.regex.Pattern;

import static org.freequantdb.modules.catalog.service.CatalogPresentation.object;

/** Validate a complete upstream snapshot before taking the local catalog writer lock and applying its merge. */
@Service
public class CatalogMirrorSync {
    private static final Pattern GITHUB_PATH = Pattern.compile("/([A-Za-z0-9-]+)/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)(/[^%]*)?");

    static Map<String,String> githubArchive(String source) {
        final URI uri;
        try { uri = URI.create(source); } catch (IllegalArgumentException error) { return Map.of(); }
        if (!"https".equals(uri.getScheme()) || !"raw.githubusercontent.com".equalsIgnoreCase(uri.getRawAuthority()))
            return Map.of();
        var match = GITHUB_PATH.matcher(uri.getRawPath());
        if (!match.matches()) return Map.of();
        String owner = match.group(1), repo = match.group(2), ref = match.group(3);
        String directory = match.group(4) == null ? "" : match.group(4);
        var parts = new ArrayList<>(Arrays.asList(directory.split("/", -1)));
        parts.add(repo); parts.add(ref);
        if (parts.contains(".") || parts.contains("..")) return Map.of();
        return Map.of("archive", "https://codeload.github.com/" + owner + "/" + repo + "/zip/" + ref,
                      "prefix", repo + "-" + ref + directory + "/");
    }
    private static final List<String> COMPONENTS = List.of("index.json", "labels.json", "easytier.json", "README.md");
    private static final int FETCH_CONCURRENCY = 4;
    private final ExecutorService downloads = Executors.newFixedThreadPool(FETCH_CONCURRENCY);
    @PreDestroy void close() { downloads.shutdownNow(); }

    private final LocalCatalogScan scans;
    private final MirrorCatalog mirrors;
    private final LocalCatalogFiles files;
    private final ObjectMapper json;
    private final CatalogSyncPolicy policy;
    private final CatalogTransactions transactions;
    private final NetworkProfiles network;
    private final AsyncOperations jobs;

    public CatalogMirrorSync(MirrorCatalog mirrors, LocalCatalogFiles files, ObjectMapper json, CatalogSyncPolicy policy,
                             CatalogTransactions transactions, NetworkProfiles network, AsyncOperations jobs, LocalCatalogScan scans) {
        this.scans = scans;
        this.mirrors = mirrors;
        this.files = files;
        this.json = json;
        this.policy = policy;
        this.transactions = transactions;
        this.network = network;
        this.jobs = jobs;
    }

    @SdkOperation("catalog.test_mirror")
    public CompletableFuture<Map<String,Object>> testMirror(Map<String,Object> args) {
        return catalogMirrorSync(Step.TEST_MIRROR, args);
    }

    @SdkOperation("catalog.sync_mirror")
    public CompletableFuture<Map<String,Object>> syncMirror(Map<String,Object> args) {
        return catalogMirrorSync(Step.SYNC_MIRROR, args);
    }

    private enum Step {
        TEST_MIRROR, SYNC_MIRROR
    }

    private CompletableFuture<Map<String,Object>> catalogMirrorSync(Step op, Map<String,Object> args) {
        return jobs.submit(() -> {
            try {
                Path root = Path.of((String)args.get("root")).toAbsolutePath().normalize();
                return Map.of("value", (op == Step.TEST_MIRROR) ? fetch(root, null, args) : sync(root, syncOptions(root, args)));
            } catch (IOException error) { throw new UncheckedIOException(error.getMessage(), error); }
        });
    }

    private Map<String,Object> syncOptions(Path root, Map<String,Object> args) {
        var options = new HashMap<>(CatalogLocation.sync(root.toString(), (String) args.get("source"),
                (String) args.get("default_source")));
        for (var key : List.of("base", "prefix", "archive"))
            if (args.containsKey(key)) options.put(key, args.get(key));
        return options;
    }

    Map<String,Object> sync(Path root, Map<String,Object> args) throws IOException {
        Path lock = LocalFileEvidence.checked(root,".state/catalog/sync.lock");
        Files.createDirectories(lock.getParent());
        try (var single = RootFileLock.acquire(lock)) {
            Path work = Files.createTempDirectory(lock.getParent(),"mirror-");
            try {
                var snapshot = fetch(root,work,args);
                try (var ignored = transactions.lock(root)) {
                    var result = apply(root,work,args);
                    var changed = new ArrayList<>(strings(result,"added"));
                    changed.addAll(strings(result,"updated"));
                    var request = new HashMap<>(args);
                    request.put("primary",args.get("default_source"));
                    request.put("changed",changed);
                    var all = new LinkedHashMap<>(scans.scanUnderLock(request));
                    all.putAll(result);
                    if (snapshot.containsKey("transport")) all.put("transport",snapshot.get("transport"));
                    return all;
                }
            } finally {
                Files.walkFileTree(work, new SimpleFileVisitor<>() {
                    @Override public FileVisitResult visitFile(Path file, java.nio.file.attribute.BasicFileAttributes attrs) throws IOException {
                        Files.delete(file);
                        return FileVisitResult.CONTINUE;
                    }
                    @Override public FileVisitResult postVisitDirectory(Path directory, IOException failed) throws IOException {
                        if (failed != null) throw failed;
                        Files.delete(directory);
                        return FileVisitResult.CONTINUE;
                    }
                });
            }
        }
    }

    @FunctionalInterface private interface Reader { byte[] read(String name, boolean optional) throws IOException; }
    private static final class ConnectionLost extends IOException { ConnectionLost(String message) { super(message); } }

    private Map<String,Object> fetch(Path root, Path work, Map<String,Object> args) throws IOException {
        return fromSource(root, work != null, args, (reader, viaArchive) -> {
            var snapshot = snapshot(work, reader, Boolean.TRUE.equals(args.get("primary")),
                    !viaArchive && ((String)args.get("base")).matches("https?://.*"));
            if (viaArchive) snapshot.put("transport", "github_archive");
            return snapshot;
        });
    }

    /** Fetch one editable component without modifying either the mirror cache or the managed catalog. */
    public byte[] readComponent(Path root, Map<String,Object> transport, String name) throws IOException {
        if (!COMPONENTS.contains(name)) throw new IllegalArgumentException("Invalid component path");
        for (int attempt = 1; ; attempt++) {
            try { return fromSource(root, false, transport, (reader, viaArchive) -> reader.read(name, false)); }
            catch (ConnectionLost unavailable) {
                if (attempt == 3) throw unavailable;
                try { Thread.sleep(500); }
                catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Catalog component fetch interrupted", interrupted);
                }
            }
        }
    }

    @FunctionalInterface private interface ReadFrom<T> { T apply(Reader reader, boolean viaArchive) throws IOException; }

    private <T> T fromSource(Path root, boolean cache, Map<String,Object> args, ReadFrom<T> action) throws IOException {
        String source = (String)args.get("base");
        boolean remote = source.startsWith("http://") || source.startsWith("https://");
        var options = new HashMap<String,Object>();
        options.put("root", source);
        options.put("remote", remote);
        if (cache) options.put("cache", LocalFileEvidence.checked(root, ".state/catalog/http").toString());
        Reader raw = (name, optional) -> {
            var request = new HashMap<>(options);
            request.put("relative", name);
            request.put("optional", optional);
            Map<String,Object> result;
            try { result = mirrors.read(request); }
            catch (java.nio.file.NoSuchFileException missing) {
                throw new IOException("Cannot read catalog object " + name + ": No such file or directory", missing);
            }
            catch (IOException e) { throw new IOException("Cannot read catalog object " + name + ": " + e.getMessage(), e); }
            if (result.containsKey("network_error")) throw new ConnectionLost("Cannot read catalog object " + name + ": " + result.get("network_error"));
            if (result.containsKey("status")) throw new IOException("Cannot read catalog object " + name + ": Catalog mirror HTTP " + result.get("status"));
            return (byte[])result.get("payload");
        };
        try {
            return action.apply(raw, false);
        } catch (ConnectionLost failure) {
            var fallback = args.get("archive") instanceof String ? args : githubArchive(source);
            if (!(fallback.get("archive") instanceof String url)) throw failure;
            try (var archive = CatalogArchive.open(URI.create(url), (String)fallback.get("prefix"))) {
                return action.apply(archive::read, true);
            } catch (CatalogArchive.NetworkFailure e) {
                throw new ConnectionLost(failure.getMessage() + ". GitHub archive fallback failed: " + e.getMessage());
            } catch (IOException | RuntimeException e) {
                throw new IOException(failure.getMessage() + ". GitHub archive fallback failed: " + e.getMessage(), e);
            }
        }
    }

    private Map<String,Object> snapshot(Path work, Reader reader, boolean primary, boolean parallel) throws IOException {
        var manifest = reader.read("index.json", false);
        Map<String,Object> root;
        try { root = files.decode(manifest); CatalogManifest.root(root); }
        catch (IOException | IllegalArgumentException e) { throw new IOException("Catalog index: " + e.getMessage(), e); }
        var datasets = PublicationPolicy.<String>list(root, "datasets");
        var packages = PublicationPolicy.<String>list(root, "packages");
        var result = new LinkedHashMap<String,Object>();
        result.put("datasets", datasets.size());
        result.put("packages", packages.size());
        if (work == null) return result;
        var components = new HashMap<String,Object>();
        var digests = new LinkedHashMap<String,Object>();
        record(work, "index.json", manifest, components);
        var translations = reader.read("labels.json", true);
        record(work, "labels.json", translations, components);
        Map<String,Object> defaults = Map.of();
        if (translations != null) {
            try { defaults = files.decode(translations); CatalogManifest.labels(defaults); }
            catch (IOException | IllegalArgumentException e) { throw new IOException("labels.json: " + e.getMessage(), e); }
        }
        if (primary) {
            for (String name : List.of("easytier.json", "README.md")) record(work, name, reader.read(name, true), components);
        }
        var indexes = new ArrayList<Map<String,Object>>();
        for (String name : datasets) {
            byte[] bytes = reader.read(name, false);
            try { indexes.add(CatalogManifest.dataset(name, files.decode(bytes))); }
            catch (IOException | IllegalArgumentException e) { throw new IOException(name + ": " + e.getMessage(), e); }
            record(work, name, bytes, digests);
        }
        var identities = new HashSet<Object>();
        for (int offset = 0; offset < packages.size();) {
            int end = Math.min(packages.size(),offset + FETCH_CONCURRENCY);
            if (!parallel || end - offset == 1) {
                String name = packages.get(offset++);
                recordPackage(fetchPackage(work,reader,name),identities,digests);
                continue;
            }
            var tasks = packages.subList(offset,end).stream().map(name -> CompletableFuture.supplyAsync(() -> {
                try { return fetchPackage(work,reader,name); }
                catch (IOException failure) { throw new CompletionException(failure); }
            },downloads)).toList();
            // Finish this bounded group before reporting an error or retrying via an archive.
            CompletableFuture.allOf(tasks.toArray(CompletableFuture[]::new)).handle((ignored,error) -> null).join();
            for (var task : tasks) {
                try { recordPackage(task.join(),identities,digests); }
                catch (CompletionException e) {
                    if (e.getCause() instanceof IOException io) throw io;
                    throw e;
                }
            }
            offset = end;
        }
        Object labels = primary || defaults.isEmpty() ? Map.of() : policy.catalogLabels(Map.of("indexes", indexes, "defaults", defaults));
        json.writeValue(work.resolve("snapshot-info.json").toFile(), Map.of("files",digests, "root",components, "labels",labels));
        return result;
    }

    private record PackageFile(String name, Object identity, String digest) {}

    private PackageFile fetchPackage(Path work, Reader reader, String name) throws IOException {
        byte[] bytes = reader.read(name,false);
        Map<String,Object> row;
        try { row = CatalogManifest.parsePackage(Map.of("path",name,"payload",files.decode(bytes),"strict",false,"required",true)); }
        catch (IOException | IllegalArgumentException invalid) { throw new IOException(name + ": " + invalid.getMessage(),invalid); }
        return new PackageFile(name,row.get("info_hash"),stage(work,name,bytes));
    }

    private static void recordPackage(PackageFile file, Set<Object> identities, Map<String,Object> digests) {
        if (!identities.add(file.identity())) throw new IllegalArgumentException("Multiple package paths use one magnet identity: " + file.name());
        digests.put(file.name(),file.digest());
    }

    private static void record(Path work, String name, byte[] bytes, Map<String,Object> hashes) throws IOException {
        hashes.put(name, bytes == null ? null : stage(work,name,bytes));
    }

    private static String stage(Path work, String name, byte[] bytes) throws IOException {
        var target = LocalFileEvidence.checked(work, name);
        Files.createDirectories(target.getParent());
        Files.write(target, bytes);
        return hash(bytes);
    }

    private Map<String,Object> apply(Path root, Path work, Map<String,Object> args) throws IOException {
        var snapshot = files.read(work, "snapshot-info.json");
        var upstream = object(snapshot, "files");
        var primaryFiles = object(snapshot, "root");
        var labels = object(snapshot, "labels");
        var before = files.records(root);
        var metadata = new HashMap<>(before);
        COMPONENTS.forEach(metadata::remove);
        var current = new HashMap<String,Object>();
        var touched = new HashSet<>(metadata.keySet());
        touched.addAll(upstream.keySet());
        for (String path : touched) current.put(path, current(root, path));
        var plan = CatalogManifest.map(policy.catalogMerge(Map.of("source", args.get("source"), "official", args.get("official"),
                "records",metadata, "remote",upstream, "current",current)));
        var candidates = strings(plan, "candidates");
        var evidence = new ArrayList<Map<String,Object>>();
        for (String name : candidates) {
            var item = new HashMap<String,Object>();
            item.put("path", name);
            if (name.endsWith("/index.json")) item.put("children", LocalCatalogFiles.paths(root, name.substring(0,name.length()-11), ".parquet.json"));
            else if (Boolean.TRUE.equals(args.get("official"))) {
                String parent = LocalCatalogFiles.indexPath(LocalCatalogFiles.scopeOf(name));
                if (upstream.containsKey(parent)) {
                    var range = object(files.read(work, parent), "provided_range");
                    if (!range.isEmpty()) {
                        try {
                            var desc = files.packageFile(root, name);
                            item.put("bounds", range);
                            item.put("published", Map.of("start_date", desc.get("start_date"), "end_date", desc.get("end_date")));
                        } catch (IllegalArgumentException | IOException malformed) { /* No trusted old range to preserve. */ }
                    }
                }
            }
            evidence.add(item);
        }
        var removed = stringList(policy.catalogRetire(Map.of("official",args.get("official"),
                "candidates", candidates, "evidence", evidence)));
        var changes = new LinkedHashMap<String,Path>();
        var records = new HashMap<>(object(plan, "records"));
        for (String name : COMPONENTS) if (before.containsKey(name)) records.put(name, before.get(name));
        var added = strings(plan,"added");
        var updated = strings(plan,"updated");
        for (var paths : List.of(added, updated)) for (String name : paths) changes.put(name, LocalFileEvidence.checked(work, name));
        for (String name : removed) { records.remove(name); changes.put(name, null); }
        for (String name : upstream.keySet()) {
            if (!name.endsWith("/index.json")) continue;
            var prior = object(records, name);
            if (!Objects.equals(args.get("source"), prior.get("source")) || Boolean.TRUE.equals(prior.get("hidden"))) continue;
            var enriched = new HashMap<>(prior);
            if (labels.containsKey(name)) enriched.put("catalog_labels", labels.get(name));
            else enriched.remove("catalog_labels");
            records.put(name, enriched);
        }
        if (Boolean.TRUE.equals(args.get("primary"))) {
            var local = new HashMap<String,Object>();
            var previous = new HashMap<String,Object>();
            for (String name : COMPONENTS) {
                local.put(name, current(root, name));
                previous.put(name, object(records, name));
            }
            var components = CatalogManifest.map(policy.catalogRootFiles(Map.of("source", args.get("source"),
                    "records",previous, "current",local, "remote",primaryFiles)));
            for (String name : strings(components, "write")) {
                if (name.equals("easytier.json") && primaryFiles.get(name) != null)
                    network.networkPublicConfig(Map.of("config", files.read(work, name)));
                changes.put(name, primaryFiles.get(name) == null ? null : LocalFileEvidence.checked(work, name));
            }
            var newRoot = object(components, "records");
            for (String name : COMPONENTS) {
                var item = object(newRoot,name);
                if (item.isEmpty()) records.remove(name);
                else records.put(name,item);
            }
        }
        transactions.apply(root, changes, changes.isEmpty() && records.equals(before) ? null : records);
        var hidden = records.keySet().stream().filter(name -> Boolean.TRUE.equals(object(records,name).get("hidden"))).sorted().toList();
        return Map.of("added",added, "updated",updated, "removed",removed, "hidden",hidden, "source",args.get("source"));
    }

    private static String current(Path root, String name) throws IOException {
        var file = LocalFileEvidence.checked(root, "catalog/" + name);
        try {
            if (Files.size(file) > MirrorCatalog.MAX_CATALOG) throw new IOException("Catalog descriptor exceeds the supported size");
            return hash(Files.readAllBytes(file));
        } catch (NoSuchFileException missing) { return null; }
    }

    private static String hash(byte[] bytes) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)); }
        catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
    }

    private static List<String> strings(Map<String,Object> map, String key) { return stringList(map.get(key)); }
    private static List<String> stringList(Object list) { return ((Collection<?>) list).stream().map(String.class::cast).toList(); }
}
