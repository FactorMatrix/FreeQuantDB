package org.freequantdb.modules.catalog.service;


import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.infrastructure.network.NetworkProfiles;
import org.freequantdb.infrastructure.sqlite.RootFileLock;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.api.CatalogScanHook;
import org.freequantdb.modules.catalog.model.CatalogLocation;
import org.freequantdb.modules.catalog.model.CatalogLocation.Sync;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;

import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.*;
import java.security.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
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
    private static final List<String> DATASET_SIBLINGS = List.of("schema.json", "state.json", "README.md");
    private static boolean isDatasetSibling(String name) {
        for (String sibling : DATASET_SIBLINGS) {
            if (name.endsWith("/" + sibling)) return true;
        }
        return false;
    }
    private static final int FETCH_CONCURRENCY = 4;
    private final ExecutorService downloads = Executors.newFixedThreadPool(FETCH_CONCURRENCY);
    @PreDestroy void close() { downloads.shutdownNow(); }

    private final CatalogScanHook scans;
    private final MirrorCatalog mirrors;
    private final LocalCatalogFiles files;
    private final CatalogSyncPolicy policy;
    private final CatalogTransactions transactions;
    private final NetworkProfiles network;
    private final AsyncOperations jobs;
    private final ExecutionRouter router;

    public CatalogMirrorSync(MirrorCatalog mirrors, LocalCatalogFiles files, CatalogSyncPolicy policy,
                             CatalogTransactions transactions, NetworkProfiles network, AsyncOperations jobs,
                             CatalogScanHook scans, ExecutionRouter router) {
        this.scans = scans;
        this.mirrors = mirrors;
        this.files = files;
        this.policy = policy;
        this.transactions = transactions;
        this.network = network;
        this.jobs = jobs;
        this.router = router;
    }

    @SdkOperation("catalog.test_mirror")
    public CompletableFuture<Map<String,Object>> testMirror(Map<String,Object> args) {
        return jobs.remote(() -> Map.of("value", fetch(root(args), null, transport(args), new StepReporter(null)).summary()));
    }

    @SdkOperation("catalog.sync_mirror")
    public CompletableFuture<Map<String,Object>> syncMirror(Map<String,Object> args) {
        return jobs.remote(() -> Map.of("value", sync(root(args), CatalogLocation.sync(
                (String)args.get("source"), (String)args.get("default_source"), args))));
    }

    private static Path root(Map<String,Object> args) {
        return Path.of((String)args.get("root")).toAbsolutePath().normalize();
    }

    Map<String,Object> sync(Path root, Sync sync) throws IOException {
        return sync(root, sync, null);
    }

    Map<String,Object> sync(Path root, Sync sync, BiConsumer<Double, String> progress) throws IOException {
        var reporter = new StepReporter(progress);
        reporter.emit(0.02, "获取锁 · 等待目录同步锁", true);
        Path lock = LocalFileEvidence.checked(root,".state/catalog/sync.lock");
        Files.createDirectories(lock.getParent());
        try (var single = RootFileLock.acquire(lock)) {
            Path work = Files.createTempDirectory("fqdb-mirror-").toRealPath();
            try {
                var snapshot = fetch(root, work, sync, reporter);
                try (var ignored = transactions.lock(root)) {
                    reporter.emit(0.81, "合并目录 · 正在比对本地 catalog", true);
                    var result = apply(root, work, sync, snapshot, reporter);
                    var changed = new ArrayList<>(result.added());
                    changed.addAll(result.updated());
                    reporter.emit(0.90, "扫描本地 · 正在核对目录与本地文件", true);
                    var request = Map.<String,Object>of("root",root.toString(),
                            "primary",sync.defaultSource(),"changed",changed);
                    var all = new LinkedHashMap<>(scans.scanUnderExistingLock(request, p -> {
                        int done = p.get("done") instanceof Number n ? n.intValue() : 0;
                        int total = p.get("total") instanceof Number n ? n.intValue() : 0;
                        String detail = p.get("detail") instanceof String s ? s : "";
                        if (total > 0) {
                            double frac = 0.90 + 0.07 * done / total;
                            String label = "扫描本地 · " + done + "/" + total + (detail.isEmpty() ? "" : " · " + detail);
                            reporter.emit(frac, label, done == 1 || done == total);
                        } else if (!detail.isEmpty()) {
                            reporter.emit(0.90, "扫描本地 · " + detail, false);
                        }
                    }));
                    all.put("source",sync.source());
                    all.put("added",result.added());
                    all.put("updated",result.updated());
                    all.put("removed",result.removed());
                    all.put("hidden",result.hidden());
                    if (snapshot.viaArchive()) all.put("transport","github_archive");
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

    private static Sync transport(Map<String,Object> args) {
        var base = (String)args.get("base");
        return new Sync(base, null, base, (String)args.get("archive"), (String)args.get("prefix"));
    }

    private record Changes(List<String> added, List<String> updated, List<String> removed, List<String> hidden) {}

    private record Snapshot(int datasets, int packages, boolean viaArchive, Map<String,String> files,
                            Map<String,String> components, Map<String,Object> labels) {
        Map<String,Object> summary() {
            return viaArchive ? Map.of("datasets", datasets, "packages", packages, "transport", "github_archive")
                    : Map.of("datasets", datasets, "packages", packages);
        }
    }

    private static final class StepReporter {
        private static final long MIN_INTERVAL_NANOS = 200_000_000L;
        private final BiConsumer<Double, String> sink;
        private long lastAt;
        private double maxFraction;

        StepReporter(BiConsumer<Double, String> sink) {
            this.sink = sink;
        }

        void emit(double fraction, String detail, boolean force) {
            if (sink == null) return;
            long now = System.nanoTime();
            if (!force && lastAt != 0L && now - lastAt < MIN_INTERVAL_NANOS) return;
            lastAt = now;
            double clamped = Math.max(maxFraction, Math.max(0.0, Math.min(1.0, fraction)));
            maxFraction = clamped;
            sink.accept(clamped, detail);
        }
    }

    private Snapshot fetch(Path root, Path work, Sync sync, StepReporter reporter) throws IOException {
        return fromSource(root, work != null, sync, reporter, (reader, viaArchive) ->
                snapshot(work, reader, sync.primary(), viaArchive,
                        !viaArchive && sync.base().matches("https?://.*"), reporter));
    }

    /** Fetch one editable component without modifying either the mirror cache or the managed catalog. */
    public byte[] readComponent(Path root, Map<String,Object> transport, String name) throws IOException {
        if (!COMPONENTS.contains(name)) throw new IllegalArgumentException("Invalid component path");
        var noop = new StepReporter(null);
        for (int attempt = 1; ; attempt++) {
            try { return fromSource(root, false, transport(transport), noop, (reader, viaArchive) -> reader.read(name, false)); }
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

    private <T> T fromSource(Path root, boolean cache, Sync args, StepReporter reporter, ReadFrom<T> action) throws IOException {
        String source = args.base();
        boolean remote = source.startsWith("http://") || source.startsWith("https://");
        var location = new MirrorCatalog.Source(source, remote,
                cache ? LocalFileEvidence.checked(root, ".state/catalog/http") : null);
        Reader raw = (name, optional) -> {
            MirrorCatalog.Result result;
            try { result = mirrors.read(location, name, optional); }
            catch (java.nio.file.NoSuchFileException missing) {
                throw new IOException("Cannot read catalog object " + name + ": No such file or directory", missing);
            }
            catch (IOException e) { throw new IOException("Cannot read catalog object " + name + ": " + e.getMessage(), e); }
            if (result instanceof MirrorCatalog.Content content) return content.bytes();
            if (result instanceof MirrorCatalog.NetworkError error)
                throw new ConnectionLost("Cannot read catalog object " + name + ": " + error.message());
            throw new IOException("Cannot read catalog object " + name + ": Catalog mirror HTTP "
                    + ((MirrorCatalog.HttpError)result).status());
        };
        try {
            return action.apply(raw, false);
        } catch (ConnectionLost failure) {
            var fallback = args.archive() == null ? githubArchive(source) : Map.of("archive",args.archive(),"prefix",args.prefix());
            var url = fallback.get("archive");
            if (url == null) throw failure;
            reporter.emit(0.08, "回退归档 · 正在下载 GitHub 仓库归档", true);
            try (var archive = CatalogArchive.open(URI.create(url), fallback.get("prefix"))) {
                return action.apply(archive::read, true);
            } catch (CatalogArchive.NetworkFailure e) {
                throw new ConnectionLost(failure.getMessage() + ". GitHub archive fallback failed: " + e.getMessage());
            } catch (IOException | RuntimeException e) {
                throw new IOException(failure.getMessage() + ". GitHub archive fallback failed: " + e.getMessage(), e);
            }
        }
    }

    private Snapshot snapshot(Path work, Reader reader, boolean primary, boolean viaArchive,
                              boolean parallel, StepReporter reporter) throws IOException {
        String sourceTag = viaArchive ? "（归档）" : "";
        reporter.emit(0.05, "读取索引" + sourceTag + " · index.json", true);
        var manifest = reader.read("index.json", false);
        Map<String,Object> root;
        try { root = files.decode(manifest); CatalogManifest.root(root); }
        catch (IOException | IllegalArgumentException e) { throw new IOException("Catalog index: " + e.getMessage(), e); }
        var datasets = PublicationPolicy.<String>list(root, "datasets");
        var packages = PublicationPolicy.<String>list(root, "packages");
        if (work == null) return new Snapshot(datasets.size(), packages.size(), viaArchive, Map.of(), Map.of(), Map.of());
        var components = new HashMap<String,String>();
        var digests = new LinkedHashMap<String,String>();
        record(work, "index.json", manifest, components);
        reporter.emit(0.07, "读取索引" + sourceTag + " · labels.json", true);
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
        int dsTotal = datasets.size();
        for (int i = 0; i < dsTotal; i++) {
            String name = datasets.get(i);
            reporter.emit(0.10 + 0.15 * (i + 1) / Math.max(1, dsTotal),
                    "拉取数据集" + sourceTag + " · " + (i + 1) + "/" + dsTotal + " · " + name,
                    i == 0 || i + 1 == dsTotal);
            byte[] bytes = reader.read(name, false);
            try { indexes.add(CatalogManifest.dataset(name, files.decode(bytes))); }
            catch (IOException | IllegalArgumentException e) { throw new IOException(name + ": " + e.getMessage(), e); }
            record(work, name, bytes, digests);
            String prefix = name.substring(0, name.length() - "index.json".length());
            for (String sibling : DATASET_SIBLINGS) {
                byte[] extra = reader.read(prefix + sibling, true);
                if (extra != null) record(work, prefix + sibling, extra, digests);
            }
        }
        var identities = new HashSet<String>();
        int pkgTotal = packages.size();
        for (int offset = 0; offset < pkgTotal;) {
            int end = Math.min(pkgTotal, offset + FETCH_CONCURRENCY);
            String sample = packages.get(offset);
            reporter.emit(0.25 + 0.55 * end / Math.max(1, pkgTotal),
                    "拉取数据包" + sourceTag + " · " + end + "/" + pkgTotal + " · " + sample,
                    offset == 0 || end == pkgTotal);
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
        Map<String,Object> labels = primary || defaults.isEmpty() ? Map.of() : policy.labels(indexes, defaults);
        return new Snapshot(datasets.size(),packages.size(),viaArchive,digests,components,labels);
    }

    private record PackageFile(String name, String identity, String digest) {}

    private PackageFile fetchPackage(Path work, Reader reader, String name) throws IOException {
        byte[] bytes = reader.read(name,false);
        Map<String,Object> row;
        try { row = CatalogManifest.parsePackage(Map.of("path",name,"payload",files.decode(bytes),"strict",false,"required",true)); }
        catch (IOException | IllegalArgumentException invalid) { throw new IOException(name + ": " + invalid.getMessage(),invalid); }
        return new PackageFile(name,(String)row.get("info_hash"),stage(work,name,bytes));
    }

    private static void recordPackage(PackageFile file, Set<String> identities, Map<String,String> digests) {
        CatalogSyncPolicy.registerIdentity(identities, file.identity(), file.name());
        digests.put(file.name(),file.digest());
    }

    private static void record(Path work, String name, byte[] bytes, Map<String,String> hashes) throws IOException {
        hashes.put(name, bytes == null ? null : stage(work,name,bytes));
    }

    private static String stage(Path work, String name, byte[] bytes) throws IOException {
        var target = LocalFileEvidence.checked(work, name);
        Files.createDirectories(target.getParent());
        Files.write(target, bytes);
        return hash(bytes);
    }

    /**
     * Unified data-side handler for {@code catalog.prepare_sync}, executed verbatim in local mode
     * and inside {@code DataLocalWorker} over SSH. Reads {@code sync.json}, hashes all touched
     * catalog files in parallel on the data host, and gathers bounds/children for retire checks.
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> executeDataSidePrepare(
            Path root,
            Map<String, Object> payload,
            int ioConcurrency,
            Consumer<Map<String, Object>> onProgress) throws IOException {
        Path realRoot = root.toRealPath();
        transactions.recoverIfNeeded(realRoot);
        Map<String, Object> before = files.records(realRoot);
        var upstreamSet = new LinkedHashSet<String>();
        if (payload.get("paths") instanceof List<?> rawPaths) {
            for (Object item : rawPaths) {
                if (item instanceof String s && !s.isBlank()) upstreamSet.add(s);
            }
        }
        var touchedSet = new LinkedHashSet<String>();
        for (String name : before.keySet()) if (!COMPONENTS.contains(name)) touchedSet.add(name);
        touchedSet.addAll(upstreamSet);
        touchedSet.addAll(COMPONENTS);
        var touched = List.copyOf(touchedSet);
        int total = touched.size();
        int threads = Math.max(1, Math.min(8, ioConcurrency));
        var hashes = new ConcurrentHashMap<String, String>();
        var done = new AtomicInteger();
        var lastEmit = new long[1];
        var emitLock = new Object();
        ExecutorService pool = threads > 1 && total >= 4
                ? Executors.newFixedThreadPool(Math.min(threads, total))
                : null;
        try {
            var futures = new ArrayList<CompletableFuture<Void>>(total);
            for (String rel : touched) {
                Runnable task = () -> {
                    try {
                        String digest = current(realRoot, rel);
                        if (digest != null) hashes.put(rel, digest);
                    } catch (IOException error) {
                        throw new UncheckedIOException(rel + ": " + error.getMessage(), error);
                    }
                    int count = done.incrementAndGet();
                    if (onProgress != null) {
                        long now = System.nanoTime();
                        boolean send;
                        synchronized (emitLock) {
                            send = count == 1 || count == total || now - lastEmit[0] >= 200_000_000L;
                            if (send) lastEmit[0] = now;
                        }
                        if (send) {
                            onProgress.accept(Map.of(
                                    "phase", "hashing",
                                    "done", count,
                                    "total", total,
                                    "detail", rel));
                        }
                    }
                };
                if (pool != null) futures.add(CompletableFuture.runAsync(task, pool));
                else task.run();
            }
            if (pool != null) {
                try {
                    CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();
                } catch (CompletionException error) {
                    if (error.getCause() instanceof UncheckedIOException uio) throw uio.getCause();
                    if (error.getCause() instanceof RuntimeException rt) throw rt;
                    throw new IOException(error.getCause());
                }
            }
        } catch (UncheckedIOException uio) {
            throw uio.getCause();
        } finally {
            if (pool != null) pool.shutdownNow();
        }

        // Gather range/child metadata only for local catalog records missing from upstream (for retire()).
        var candidateRanges = new LinkedHashMap<String, Map<String, String>>();
        var candidatePackages = new LinkedHashMap<String, List<String>>();
        for (String name : before.keySet()) {
            if (COMPONENTS.contains(name) || upstreamSet.contains(name)) continue;
            if (name.endsWith("/index.json")) {
                candidatePackages.put(name, LocalCatalogFiles.paths(
                        realRoot, name.substring(0, name.length() - 11), ".parquet.json"));
            } else if (!isDatasetSibling(name)) {
                try {
                    var published = files.packageFile(realRoot, name);
                    var start = published.get("start_date") instanceof String s ? s : null;
                    var end = published.get("end_date") instanceof String s ? s : null;
                    if (start != null && end != null) {
                        candidateRanges.put(name, Map.of("start_date", start, "end_date", end));
                    }
                } catch (NoSuchFileException missing) {
                    // Already absent on disk; retire() handles removal cleanly.
                }
            }
        }

        var nullableHashes = new LinkedHashMap<String, String>(total);
        for (String rel : touched) nullableHashes.put(rel, hashes.get(rel));
        var out = new LinkedHashMap<String, Object>();
        out.put("records", before);
        out.put("hashes", nullableHashes);
        out.put("candidate_ranges", candidateRanges);
        out.put("candidate_packages", candidatePackages);
        return out;
    }

    @SuppressWarnings("unchecked")
    private Changes apply(Path root, Path work, Sync sync, Snapshot snapshot, StepReporter reporter) throws IOException {
        var upstream = snapshot.files();
        var primaryFiles = snapshot.components();
        var labels = snapshot.labels();

        // 1. Batch-hash touched catalog files & read sync.json on the data host (1 RPC).
        var preparePayload = Map.<String, Object>of("paths", List.copyOf(upstream.keySet()));
        var prepared = router.execute(
                null,
                root,
                "catalog.prepare_sync",
                preparePayload,
                Duration.ofMinutes(10),
                p -> {
                    int done = p.get("done") instanceof Number n ? n.intValue() : 0;
                    int total = p.get("total") instanceof Number n ? n.intValue() : 0;
                    String detail = p.get("detail") instanceof String s ? s : "";
                    if (total > 0) {
                        double frac = 0.81 + 0.04 * done / total;
                        reporter.emit(frac, "合并目录 · 比对 " + done + "/" + total + " · " + detail,
                                done == 1 || done == total);
                    }
                },
                this::executeDataSidePrepare);

        var before = (Map<String, Object>) prepared.getOrDefault("records", Map.of());
        var allHashes = (Map<String, String>) prepared.getOrDefault("hashes", Map.of());
        var candidateRanges = (Map<String, Map<String, String>>) prepared.getOrDefault("candidate_ranges", Map.of());
        var candidatePackages = (Map<String, List<String>>) prepared.getOrDefault("candidate_packages", Map.of());

        var metadata = new HashMap<>(before);
        COMPONENTS.forEach(metadata::remove);
        var current = new HashMap<String, String>();
        var touched = new HashSet<>(metadata.keySet());
        touched.addAll(upstream.keySet());
        for (String path : touched) current.put(path, allHashes.get(path));
        var plan = policy.merge(sync.source(), current, upstream, metadata);
        var removed = retire(work, upstream, plan.candidates(), candidateRanges, candidatePackages);

        var writes = new LinkedHashMap<String, String>();
        var deletes = new ArrayList<String>();
        var records = plan.records();
        for (String name : COMPONENTS) if (before.containsKey(name)) records.put(name, before.get(name));
        var added = plan.added();
        var updated = plan.updated();
        for (var paths : List.of(added, updated)) {
            for (String name : paths) {
                byte[] bytes = Files.readAllBytes(LocalFileEvidence.checked(work, name));
                writes.put(name, Base64.getEncoder().encodeToString(bytes));
            }
        }
        for (String name : removed) {
            records.remove(name);
            deletes.add(name);
        }
        for (String name : upstream.keySet()) {
            if (!name.endsWith("/index.json")) continue;
            var prior = object(records, name);
            if (Boolean.TRUE.equals(prior.get("hidden"))) continue;
            boolean orphan = sync.primary() && prior.get("source") == null && prior.get("digest") == null;
            if (!orphan && !Objects.equals(sync.source(), prior.get("source"))) continue;
            var enriched = new HashMap<>(prior);
            if (labels.containsKey(name)) enriched.put("catalog_labels", labels.get(name));
            else enriched.remove("catalog_labels");
            records.put(name, enriched);
        }
        if (sync.primary()) {
            var local = new HashMap<String, String>();
            var previous = new HashMap<String, Object>();
            for (String name : COMPONENTS) {
                local.put(name, allHashes.get(name));
                previous.put(name, object(records, name));
            }
            var components = policy.rootFiles(sync.source(), local, primaryFiles, previous);
            for (String name : components.write()) {
                if (name.equals("easytier.json") && primaryFiles.get(name) != null)
                    network.networkPublicConfig(Map.of("config", files.read(work, name)));
                if (primaryFiles.get(name) == null) {
                    deletes.add(name);
                } else {
                    byte[] bytes = Files.readAllBytes(LocalFileEvidence.checked(work, name));
                    writes.put(name, Base64.getEncoder().encodeToString(bytes));
                }
            }
            var newRoot = components.records();
            for (String name : COMPONENTS) {
                var item = object(newRoot, name);
                if (item.isEmpty()) records.remove(name);
                else records.put(name, item);
            }
        }

        int skipped = Math.max(0, upstream.size() - added.size() - updated.size());
        boolean recordsChanged = !records.equals(before);
        if (!writes.isEmpty() || !deletes.isEmpty() || recordsChanged) {
            var applyPayload = new LinkedHashMap<String, Object>();
            applyPayload.put("writes", writes);
            applyPayload.put("deletes", deletes);
            applyPayload.put("records", recordsChanged ? records : null);
            applyPayload.put("skipped", skipped);
            router.execute(
                    null,
                    root,
                    "catalog.apply_batch",
                    applyPayload,
                    Duration.ofMinutes(10),
                    p -> {
                        int done = p.get("done") instanceof Number n ? n.intValue() : 0;
                        int total = p.get("total") instanceof Number n ? n.intValue() : 0;
                        int up = p.get("updated") instanceof Number n ? n.intValue() : 0;
                        int sk = p.get("skipped") instanceof Number n ? n.intValue() : skipped;
                        String detail = p.get("detail") instanceof String s ? s : "";
                        double frac = total > 0 ? 0.85 + 0.04 * done / total : 0.89;
                        String label = "合并目录 · 写入 " + done + "/" + total
                                + (detail.isEmpty() ? "" : " · " + detail)
                                + "（已更新 " + up + "，已跳过 " + sk + "）";
                        reporter.emit(frac, label, done == 1 || done == total);
                    },
                    transactions::executeDataSideApply);
        } else {
            reporter.emit(0.89, "合并目录 · 无变更（已更新 0，已跳过 " + skipped + "）", true);
        }
        var hidden = records.keySet().stream().filter(name -> Boolean.TRUE.equals(object(records, name).get("hidden"))).sorted().toList();
        return new Changes(List.copyOf(added), List.copyOf(updated), List.copyOf(removed), hidden);
    }

    /** A bounded feed may omit unchanged periods. Preserve those until explicitly
     * superseded by an archive. Never retire a parent with surviving children. */
    private Set<String> retire(
            Path work,
            Map<String, String> remote,
            Set<String> candidates,
            Map<String, Map<String, String>> candidateRanges,
            Map<String, List<String>> candidatePackages) throws IOException {
        var removed = new TreeSet<String>();
        for (String name : candidates) {
            if (name.endsWith("/index.json")) continue;
            if (isDatasetSibling(name)) {
                removed.add(name);
                continue;
            }
            String parent = LocalCatalogFiles.indexPath(LocalCatalogFiles.scopeOf(name));
            if (remote.containsKey(parent)) {
                var bounds = object(files.read(work, parent), "provided_range");
                if (!bounds.isEmpty() && !archived(remote, name)) {
                    var published = candidateRanges.get(name);
                    if (published != null
                            && published.get("end_date").compareTo((String) bounds.get("start_date")) >= 0
                            && published.get("start_date").compareTo((String) bounds.get("end_date")) <= 0)
                        continue;
                }
            }
            removed.add(name);
        }
        for (String name : candidates) {
            if (name.endsWith("/index.json")
                    && removed.containsAll(candidatePackages.getOrDefault(name, List.of()))) {
                removed.add(name);
            }
        }
        return removed;
    }

    private static boolean archived(Map<String,String> remote, String name) {
        String scope = LocalCatalogFiles.scopeOf(name);
        String period = name.substring(name.lastIndexOf('/') + 1, name.length() - ".parquet.json".length());
        for (int n = 4; n < period.length(); n += 2) {
            if (remote.containsKey(CatalogManifest.filePath(scope, period.substring(0, n)) + ".json")) return true;
        }
        return false;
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

}
