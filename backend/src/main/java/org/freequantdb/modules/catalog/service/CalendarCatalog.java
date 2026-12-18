package org.freequantdb.modules.catalog.service;

import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.catalog.model.CalendarEvidence;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.query.service.CoverageService;
import org.freequantdb.modules.storage.model.LocalFileEvidence;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardWatchEventKinds;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** Serve published calendar facts before observing any local package or transfer. */
@Service
public final class CalendarCatalog implements ManagementDomain {
    private static final TypeReference<Map<String, Object>> OBJECT = new TypeReference<>() {};
    private static final long CATALOG_TTL = Duration.ofMinutes(3).toNanos();
    private static final long IDLE_LOCAL_TTL = Duration.ofMinutes(2).toNanos();
    private static final long FAST_LOCAL_TTL = Duration.ofMillis(500).toNanos();
    private static final long FOCUSED_LOCAL_TTL = Duration.ofSeconds(5).toNanos();
    private static final long RETRY = Duration.ofSeconds(1).toNanos();
    private static final int MAX_SCOPES = 16;

    private final ObjectReader reader;
    private final CoverageService coverage;
    private final CalendarEvidence evidence;
    private final CalendarCache cache;
    private final Worker catalogReads = new Worker("fqdb-calendar-catalog");
    private final Worker localReads = new Worker("fqdb-calendar-evidence");
    private final ScheduledExecutorService maintenance = Executors.newSingleThreadScheduledExecutor(
            task -> background(task, "fqdb-calendar-maintenance"));
    private final Map<Key, Scope> scopes = new LinkedHashMap<>();
    private final Set<String> diskCacheInvalidated = new LinkedHashSet<>();
    private record Watched(Key scope, boolean payloads) {}
    private final Map<WatchKey, Watched> directories = new HashMap<>();
    private final WatchService watcher;
    private volatile Path warmRoot;
    private FileStamp warmRegistry;
    private LocalDate warmDate;
    private List<String> warmScopes = List.of();

    public CalendarCatalog(ObjectMapper json, CoverageService coverage, CalendarEvidence evidence) {
        this.reader = json.readerFor(OBJECT).with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        this.coverage = coverage;
        this.evidence = evidence;
        this.cache = new CalendarCache(json);
        this.watcher = openWatcher();
        maintenance.scheduleWithFixedDelay(this::prewarm, 1, 1, TimeUnit.SECONDS);
    }

    private static WatchService openWatcher() {
        try { return Path.of(".").getFileSystem().newWatchService(); }
        catch (IOException | UnsupportedOperationException error) { return null; }
    }

    private static Thread background(Runnable task, String name) {
        var thread = new Thread(task, name);
        thread.setDaemon(true);
        thread.setPriority(Thread.NORM_PRIORITY - 1);
        return thread;
    }

    /** Each stage has one worker. An open window moves its existing task to the head of the queue. */
    private static final class Worker {
        private final LinkedBlockingDeque<Runnable> queue = new LinkedBlockingDeque<>(MAX_SCOPES);
        private final ThreadPoolExecutor executor;

        Worker(String name) {
            executor = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, queue,
                    task -> background(task, name));
            executor.prestartCoreThread();
        }

        synchronized boolean offer(Runnable task, boolean focused) {
            return !executor.isShutdown() && (focused ? queue.offerFirst(task) : queue.offerLast(task));
        }

        synchronized void prioritize(Runnable task) {
            if (queue.remove(task)) queue.offerFirst(task);
        }

        void close() { executor.shutdownNow(); }
    }

    private record Key(Path root, String scope, LocalDate today) {}
    private record FileStamp(Object identity, long size, FileTime modified) {}
    private record Stamp(FileStamp index, FileStamp registry, FileStamp transactionDirectory) {}
    private record Descriptor(Path path, String relative, FileStamp stamp) {}
    private record LocalStamp(FileStamp database, FileStamp journal) {}
    private record Sources(String fingerprint, List<Descriptor> descriptors) {}
    private record Window(Integer first, Integer last, Integer year, Integer month) {}
    private record Snapshot(CoverageService.Prepared prepared, List<Map<String, Object>> rows,
                            Map<Window, Map<String, Object>> windows) {
        static Snapshot create(CoverageService.Prepared prepared, List<Map<String, Object>> rows) {
            return new Snapshot(prepared, rows, new LinkedHashMap<>(16, 0.75f, true) {
                @Override protected boolean removeEldestEntry(Map.Entry<Window, Map<String, Object>> eldest) {
                    return size() > 24;
                }
            });
        }

        synchronized Map<String, Object> view(Window window) {
            return windows.computeIfAbsent(window,
                    key -> prepared.calculate(key.first(), key.last(), key.year(), key.month()));
        }
    }

    private static final class Scope {
        final Map<String, Object> index;
        final Stamp stamp;
        final Snapshot header;
        Snapshot published;
        Snapshot checked;
        String fingerprint;
        volatile Runnable catalogTask;
        volatile Runnable localTask;
        LocalStamp localStamp;
        long localGeneration;
        long checkedGeneration;
        long checkedAt;
        long nextAudit;
        long focusedUntil;
        long refreshAfter;
        long retryAfter;

        Scope(Map<String, Object> index, Stamp stamp, Snapshot header, long now) {
            this.index = index;
            this.stamp = stamp;
            this.header = header;
            this.refreshAfter = now;
            this.retryAfter = now;
        }
    }

    @Override public Set<String> operations() { return Set.of("calendar.read"); }

    @Override public Object handle(String operation, Map<String, Object> args) {
        try {
            return read(Path.of((String) args.get("root")).toRealPath(), CatalogPresentation.object(args, "params"));
        } catch (NoSuchFileException error) {
            throw new IllegalArgumentException("数据集目录中没有该范围。", error);
        } catch (IOException error) {
            throw new IllegalArgumentException("目录暂时无法读取，请稍后重试。", error);
        }
    }

    public Map<String, Object> read(Path root, Map<String, Object> args) throws IOException {
        return read(root, args, LocalDate.now());
    }

    Map<String, Object> read(Path root, Map<String, Object> args, LocalDate today) throws IOException {
        String scope = (String) CatalogManifest.identity(args.get("dataset") + "/" + args.get("frequency")).get("scope");
        var key = new Key(root, scope, today);
        var window = new Window(number(args, "first_year", 9999, "起始年份"),
                number(args, "last_year", 9999, "结束年份"), number(args, "year", 9999, "选中年份"),
                number(args, "month", 12, "选中月份"));
        long now = System.nanoTime();
        drainChanges();
        if (updating(key)) throw new IllegalArgumentException("磁力目录正在更新，请稍后刷新。");
        var stamp = stamp(key);
        if (stamp.index() == null) throw new NoSuchFileException(scope + "/index.json");
        var entry = scope(key, stamp, now, true);
        var localStamp = localStamp(root);
        final Snapshot view;
        final boolean catalogReady;
        final boolean verified;
        synchronized (entry) {
            entry.focusedUntil = now + FOCUSED_LOCAL_TTL;
            schedule(key, entry, now, true, localStamp);
            catalogReady = entry.published != null;
            verified = entry.checked != null && entry.localTask == null
                    && entry.checkedGeneration == entry.localGeneration && entry.catalogTask == null
                    && Objects.equals(entry.localStamp, localStamp) && now >= entry.retryAfter;
            view = entry.checked != null ? entry.checked : catalogReady ? entry.published : entry.header;
        }
        var result = new LinkedHashMap<>(view.view(window));
        result.put("provided_range", entry.index.get("provided_range"));
        result.put("catalog_ready", catalogReady);
        result.put("verification", verified ? "ready" : "pending");
        if (!catalogReady) neutralDates(result, entry.index);
        return result;
    }

    public void warm(Path root) {
        warmRoot = root;
        maintenance.execute(this::prewarm);
    }

    private void prewarm() {
        try {
            drainChanges();
            Path root = warmRoot;
            if (root == null) return;
            var today = LocalDate.now();
            var registry = fileStamp(root.resolve("catalog/index.json"));
            boolean registryChanged = !today.equals(warmDate) || !Objects.equals(warmRegistry, registry);
            if (registryChanged) {
                warmScopes = registry == null ? List.of() : registeredScopes(root);
                warmRegistry = registry;
                warmDate = today;
            }
            var candidates = new LinkedHashMap<Key, Scope>();
            synchronized (scopes) {
                scopes.forEach((key, entry) -> {
                    if (key.root().equals(root) && key.today().equals(today)) candidates.put(key, entry);
                });
            }
            for (String name : warmScopes) {
                if (candidates.size() >= MAX_SCOPES) break;
                var key = new Key(root, name, today);
                candidates.putIfAbsent(key, null);
            }
            long now = System.nanoTime();
            if (updating(root)) return;
            for (var candidate : candidates.entrySet()) {
                var key = candidate.getKey();
                var existing = candidate.getValue();
                if (existing != null && !registryChanged) {
                    synchronized (existing) {
                        if (now < existing.refreshAfter) {
                            schedule(key, existing, now, false, null);
                            continue;
                        }
                    }
                }
                try {
                    var stamp = stamp(key);
                    if (stamp.index() == null) continue;
                    var entry = scope(key, stamp, now, false);
                    synchronized (entry) { schedule(key, entry, now, false, null); }
                } catch (IOException | IllegalArgumentException ignored) {
                    // A partly edited dataset can be tried again on the next pass.
                }
            }
        } catch (IOException | RuntimeException ignored) {
            // The registry may be replaced while syncing. Keep serving available windows.
        }
    }

    private List<String> registeredScopes(Path root) throws IOException {
        var registry = jsonFile(LocalFileEvidence.checked(root, "catalog/index.json"));
        if (!(registry.get("datasets") instanceof List<?> datasets)) return List.of();
        var result = new ArrayList<String>();
        for (var item : datasets) {
            if (!(item instanceof String path) || !path.endsWith("/index.json")) continue;
            try {
                result.add((String) CatalogManifest.identity(path.substring(0, path.length() - 11)).get("scope"));
                if (result.size() == MAX_SCOPES) break;
            } catch (IllegalArgumentException ignored) {
                // Other valid dataset paths can still be prepared.
            }
        }
        return result;
    }

    private void schedule(Key key, Scope entry, long now, boolean focused, LocalStamp localStamp) {
        if (focused) {
            if (entry.catalogTask != null) catalogReads.prioritize(entry.catalogTask);
            if (entry.localTask != null) localReads.prioritize(entry.localTask);
        }
        if (now < entry.retryAfter) return;
        if (entry.catalogTask == null && now >= entry.refreshAfter) startCatalogRead(key, entry, focused);
        if (entry.published == null || entry.localTask != null) return;
        boolean localChanged = focused && !Objects.equals(entry.localStamp, localStamp);
        boolean expired = focused ? now - entry.checkedAt >= FOCUSED_LOCAL_TTL : now >= entry.nextAudit;
        if (entry.checked == null || entry.checkedGeneration != entry.localGeneration || expired || localChanged && now - entry.checkedAt >= FAST_LOCAL_TTL) {
            startLocalRead(key, entry, focused);
        }
    }

    private Scope scope(Key key, Stamp stamp, long now, boolean focused) throws IOException {
        synchronized (scopes) {
            var known = scopes.get(key);
            if (known != null && known.stamp.equals(stamp)) return touch(key, known, focused);
        }
        String relative = key.scope() + "/index.json";
        var index = jsonFile(LocalFileEvidence.checked(key.root(), "catalog/" + relative));
        index.putAll(CatalogManifest.dataset(relative, index));
        var loaded = new Scope(index, stamp, snapshot(key, index, List.of()), now);
        synchronized (scopes) {
            var known = scopes.get(key);
            if (known != null && known.stamp.equals(stamp)) return touch(key, known, focused);
            if (known != null) remove(key);
            scopes.put(key, loaded);
            if (scopes.size() > MAX_SCOPES) remove(scopes.keySet().iterator().next());
        }
        return loaded;
    }

    private Scope touch(Key key, Scope entry, boolean focused) {
        if (focused) {
            scopes.remove(key);
            scopes.put(key, entry);
        }
        return entry;
    }

    private void startCatalogRead(Key key, Scope entry, boolean focused) {
        var previous = entry.published;
        var previousFingerprint = entry.fingerprint;
        entry.catalogTask = () -> {
            try {
                if (!current(key, entry)) return;
                var sources = sources(key, entry);
                String fingerprint = sources.fingerprint();
                boolean unchanged = fingerprint.equals(previousFingerprint);
                boolean invalidated;
                synchronized (scopes) { invalidated = diskCacheInvalidated.contains(key.scope()); }
                var cached = unchanged || invalidated ? null : cache.read(key.root(), key.scope(), fingerprint);
                var packages = unchanged ? previous.rows() : cached != null ? cached : descriptors(key, entry, sources);
                var prepared = unchanged || previous != null && packages.equals(previous.rows())
                        ? previous : prepared(key, entry.index, packages);
                drainChanges();
                if (!current(key, entry) || !entry.stamp.equals(stamp(key)) || updating(key)) return;
                synchronized (entry) {
                    entry.refreshAfter = System.nanoTime() + (watcher == null ? CATALOG_TTL / 6 : CATALOG_TTL);
                    entry.fingerprint = fingerprint;
                    if (prepared != previous) {
                        entry.published = prepared;
                        entry.checked = null;
                        if (entry.localTask == null) startLocalRead(key, entry, System.nanoTime() < entry.focusedUntil);
                    }
                }
                if (!unchanged && cached == null && current(key, entry)) {
                    cache.write(key.root(), key.scope(), fingerprint, packages);
                    synchronized (scopes) {
                        if (scopes.get(key) == entry) diskCacheInvalidated.remove(key.scope());
                    }
                }
            } catch (IOException | RuntimeException error) {
                synchronized (entry) { entry.retryAfter = System.nanoTime() + RETRY; }
            } finally {
                synchronized (entry) { entry.catalogTask = null; }
            }
        };
        if (!catalogReads.offer(entry.catalogTask, focused)) {
            entry.catalogTask = null;
            entry.retryAfter = System.nanoTime() + RETRY;
        }
    }

    private void startLocalRead(Key key, Scope entry, boolean focused) {
        var published = entry.published;
        var previous = entry.checked;
        long generation = entry.localGeneration;
        entry.localTask = () -> {
            try {
                if (!current(key, entry)) return;
                var base = localStamp(key.root());
                var rows = evidence.observe(key.root(), entry.index, published.rows());
                var checked = rows.equals(published.rows()) ? published
                        : previous != null && rows.equals(previous.rows()) ? previous : prepared(key, entry.index, rows);
                synchronized (entry) {
                    if (entry.published == published) {
                        entry.checked = checked;
                        entry.localStamp = base;
                        entry.checkedGeneration = generation;
                        entry.checkedAt = System.nanoTime();
                        entry.nextAudit = entry.checkedAt + IDLE_LOCAL_TTL
                                + Math.floorMod(key.scope().hashCode(), 60) * TimeUnit.SECONDS.toNanos(1);
                    }
                }
            } catch (IOException | RuntimeException error) {
                synchronized (entry) { entry.retryAfter = System.nanoTime() + RETRY; }
            } finally {
                synchronized (entry) { entry.localTask = null; }
            }
        };
        if (!localReads.offer(entry.localTask, focused)) {
            entry.localTask = null;
            entry.retryAfter = System.nanoTime() + RETRY;
        }
    }

    private boolean current(Key key, Scope entry) {
        synchronized (scopes) { return scopes.get(key) == entry; }
    }

    private Snapshot prepared(Key key, Map<String, Object> index, List<Map<String, Object>> rows) {
        var prepared = snapshot(key, index, rows);
        prepared.prepared().timeline();
        prepared.view(new Window(null, null, null, null));
        return prepared;
    }

    private Snapshot snapshot(Key key, Map<String, Object> index, List<Map<String, Object>> rows) {
        return Snapshot.create(coverage.prepare(index, rows, key.root().toString(), key.today()), rows);
    }

    private Sources sources(Key key, Scope entry) throws IOException {
        if (updating(key)) throw new IOException("目录正在同步。");
        Path catalog = LocalFileEvidence.checked(key.root(), "catalog");
        Path directory = LocalFileEvidence.checked(key.root(), "catalog/" + key.scope());
        var descriptors = new ArrayList<Descriptor>();
        Files.walkFileTree(directory, Set.of(), 3, new SimpleFileVisitor<>() {
            @Override public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) throws IOException {
                if (!dir.equals(dir.toRealPath())) return FileVisitResult.SKIP_SUBTREE;
                watch(dir, key, entry, false);
                Path payload = key.root().resolve("data").resolve(catalog.relativize(dir));
                if (Files.isDirectory(payload, LinkOption.NOFOLLOW_LINKS) && payload.equals(payload.toRealPath()))
                    watch(payload, key, entry, true);
                return FileVisitResult.CONTINUE;
            }

            @Override public FileVisitResult visitFile(Path path, BasicFileAttributes attrs) {
                if (attrs.isRegularFile() && path.getFileName().toString().endsWith(".parquet.json")) {
                    descriptors.add(new Descriptor(path, relative(catalog, path), fileStamp(attrs)));
                }
                return FileVisitResult.CONTINUE;
            }
        });
        descriptors.sort(Comparator.comparing(Descriptor::relative));
        var fingerprint = digest();
        fingerprint.update(entry.stamp.index().toString().getBytes(StandardCharsets.UTF_8));
        for (var descriptor : descriptors) {
            fingerprint.update(descriptor.relative().getBytes(StandardCharsets.UTF_8));
            fingerprint.update((byte) 0);
            fingerprint.update(descriptor.stamp().toString().getBytes(StandardCharsets.UTF_8));
            fingerprint.update((byte) 0);
        }
        return new Sources(HexFormat.of().formatHex(fingerprint.digest()), descriptors);
    }

    private static MessageDigest digest() {
        try { return MessageDigest.getInstance("SHA-256"); }
        catch (NoSuchAlgorithmException error) { throw new IllegalStateException(error); }
    }

    private List<Map<String, Object>> descriptors(Key key, Scope entry, Sources sources) throws IOException {
        var rows = new ArrayList<Map<String, Object>>(sources.descriptors().size());
        int checked = 0;
        for (var descriptor : sources.descriptors()) {
            if (++checked % 256 == 0 && (!current(key, entry) || Thread.currentThread().isInterrupted())) {
                throw new IOException("目录准备已取消。");
            }
            try {
                var row = jsonFile(descriptor.path());
                row.putAll(CatalogManifest.parsePackage(Map.of("path", descriptor.relative(), "payload", row)));
                row.put("local_status", "missing");
                row.put("status", CatalogPresentation.status(row));
                rows.add(row);
            } catch (NoSuchFileException | IllegalArgumentException | com.fasterxml.jackson.core.JsonProcessingException error) {
                // The directory view already reports a malformed or removed descriptor as an issue.
            }
        }
        return List.copyOf(rows);
    }

    private Map<String, Object> jsonFile(Path path) throws IOException {
        try (var input = Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS)) {
            byte[] bytes = input.readNBytes(MirrorCatalog.MAX_CATALOG + 1);
            if (bytes.length > MirrorCatalog.MAX_CATALOG) throw new IllegalArgumentException("目录 JSON 超过大小限制。");
            Map<String, Object> value = reader.readValue(bytes);
            if (value == null) throw new IllegalArgumentException("目录 JSON 必须是对象。");
            return value;
        }
    }

    private static String relative(Path catalog, Path path) {
        return catalog.relativize(path).toString().replace('\\', '/');
    }

    private static boolean updating(Key key) {
        return updating(key.root());
    }

    private static boolean updating(Path root) {
        return Files.exists(root.resolve(".state/catalog/transaction.json"), LinkOption.NOFOLLOW_LINKS);
    }

    private static LocalStamp localStamp(Path root) throws IOException {
        var state = root.resolve(".state/state");
        return new LocalStamp(fileStamp(state.resolve("index.sqlite3")), fileStamp(state.resolve("index.sqlite3-wal")));
    }

    private static Stamp stamp(Key key) throws IOException {
        return new Stamp(fileStamp(key.root().resolve("catalog").resolve(key.scope()).resolve("index.json")),
                fileStamp(key.root().resolve("catalog/index.json")), fileStamp(key.root().resolve(".state/catalog")));
    }

    private static FileStamp fileStamp(Path path) throws IOException {
        try {
            return fileStamp(Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS));
        } catch (NoSuchFileException error) {
            return null;
        }
    }

    private static FileStamp fileStamp(BasicFileAttributes attrs) {
        return new FileStamp(attrs.fileKey(), attrs.size(), attrs.lastModifiedTime());
    }

    private static Integer number(Map<String, Object> args, String key, int max, String label) {
        if (args.get(key) == null) return null;
        if (args.get(key) instanceof String text && text.matches("[0-9]{1,4}")) {
            int number = Integer.parseInt(text);
            if (number >= 1 && number <= max) return number;
        }
        throw new IllegalArgumentException("无效的" + label + "。");
    }

    private static void neutralDates(Map<String, Object> result, Map<String, Object> index) {
        var bounds = CatalogPresentation.object(index, "provided_range");
        String first = (String) bounds.getOrDefault("start_date", "0001-01-01");
        String last = (String) bounds.getOrDefault("end_date", "9999-12-31");
        result.put("days", CatalogPresentation.objects(result, "days").stream().map(day -> {
            String period = (String) day.get("period");
            String date = period.substring(0, 4) + "-" + period.substring(4, 6) + "-" + period.substring(6);
            if (!"no_data".equals(day.get("data_status")) || date.compareTo(first) < 0 || date.compareTo(last) > 0) return day;
            var pending = new LinkedHashMap<>(day);
            pending.put("data_status", null);
            return pending;
        }).toList());
    }

    public void invalidate() {
        synchronized (scopes) {
            for (var key : List.copyOf(scopes.keySet())) remove(key);
        }
    }

    private void watch(Path dir, Key key, Scope entry, boolean payloads) {
        if (watcher == null) return;
        synchronized (scopes) {
            if (scopes.get(key) != entry) return;
            try {
                var watched = dir.register(watcher, StandardWatchEventKinds.ENTRY_CREATE,
                        StandardWatchEventKinds.ENTRY_DELETE, StandardWatchEventKinds.ENTRY_MODIFY);
                directories.put(watched, new Watched(key, payloads));
            } catch (IOException | UnsupportedOperationException error) {
                // Managed sync invalidation and revalidation still work on this filesystem.
            }
        }
    }

    private void drainChanges() {
        if (watcher == null) return;
        synchronized (scopes) {
            WatchKey changed;
            while ((changed = watcher.poll()) != null) {
                var watched = directories.get(changed);
                changed.pollEvents();
                if (watched == null) continue;
                Key key = watched.scope();
                if (watched.payloads()) {
                    Scope entry = scopes.get(key);
                    if (entry != null) synchronized (entry) { entry.localGeneration++; }
                    if (!changed.reset()) directories.remove(changed);
                } else {
                    diskCacheInvalidated.add(key.scope());
                    if (diskCacheInvalidated.size() > MAX_SCOPES * 2) {
                        diskCacheInvalidated.remove(diskCacheInvalidated.iterator().next());
                    }
                    remove(key);
                }
            }
        }
    }

    private void remove(Key key) {
        var removed = scopes.remove(key);
        if (removed != null) {
            var catalogTask = removed.catalogTask;
            var localTask = removed.localTask;
            if (catalogTask != null) catalogReads.queue.remove(catalogTask);
            if (localTask != null) localReads.queue.remove(localTask);
        }
        directories.entrySet().removeIf(item -> {
            if (!key.equals(item.getValue().scope())) return false;
            item.getKey().cancel();
            return true;
        });
    }

    @PreDestroy void close() {
        maintenance.shutdownNow();
        catalogReads.close();
        localReads.close();
        if (watcher != null) {
            try { watcher.close(); } catch (IOException ignored) { }
        }
    }
}
