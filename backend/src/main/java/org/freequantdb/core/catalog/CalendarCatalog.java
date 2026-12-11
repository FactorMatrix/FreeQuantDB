package org.freequantdb.core.catalog;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import jakarta.annotation.PreDestroy;
import org.freequantdb.core.coverage.CoverageService;
import org.freequantdb.core.management.ManagementDomain;
import org.freequantdb.core.storage.LocalFileEvidence;
import org.springframework.stereotype.Service;

import java.io.IOException;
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
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** Serve published calendar facts before observing any local package or transfer. */
@Service
public final class CalendarCatalog implements ManagementDomain {
    private static final TypeReference<Map<String, Object>> OBJECT = new TypeReference<>() {};
    private static final long CATALOG_TTL = Duration.ofSeconds(30).toNanos();
    private static final long LOCAL_TTL = Duration.ofSeconds(5).toNanos();
    private static final long RETRY = Duration.ofSeconds(1).toNanos();
    private static final int MAX_SCOPES = 16;

    private final ObjectReader reader;
    private final CoverageService coverage;
    private final CalendarEvidence evidence;
    private final ThreadPoolExecutor catalogReads = workers("fqdb-calendar-catalog");
    private final ThreadPoolExecutor localReads = workers("fqdb-calendar-evidence");
    private final Map<Key, Scope> scopes = new LinkedHashMap<>(16, 0.75f, true);
    private final Map<WatchKey, Key> directories = new HashMap<>();
    private final WatchService watcher;

    public CalendarCatalog(ObjectMapper json, CoverageService coverage, CalendarEvidence evidence) {
        this.reader = json.readerFor(OBJECT).with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        this.coverage = coverage;
        this.evidence = evidence;
        this.watcher = openWatcher();
    }

    private static WatchService openWatcher() {
        try { return Path.of(".").getFileSystem().newWatchService(); }
        catch (IOException | UnsupportedOperationException error) { return null; }
    }

    private static ThreadPoolExecutor workers(String name) {
        return new ThreadPoolExecutor(2, 2, 0L, TimeUnit.SECONDS, new ArrayBlockingQueue<>(MAX_SCOPES), task -> {
            var thread = new Thread(task, name);
            thread.setDaemon(true);
            return thread;
        });
    }

    private record Key(Path root, String scope, LocalDate today) {}
    private record FileStamp(Object identity, long size, FileTime modified) {}
    private record Stamp(FileStamp index, FileStamp registry, FileStamp transactionDirectory) {}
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
        Set<String> hashes = Set.of();
        Set<String> receiving = Set.of();
        boolean loading;
        boolean checking;
        long refreshAfter;
        long retryAfter;
        long checkAfter;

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
        var entry = scope(key, stamp, now);
        final Snapshot view;
        final boolean catalogReady;
        final boolean verified;
        synchronized (entry) {
            catalogReady = entry.published != null;
            var active = catalogReady ? receiving(key, entry) : Set.<String>of();
            verified = entry.checked != null && now < entry.checkAfter && entry.receiving.equals(active);
            if (!entry.loading && now >= entry.refreshAfter && now >= entry.retryAfter) startCatalogRead(key, entry);
            if (catalogReady && !verified && !entry.checking) startLocalRead(key, entry, active);
            view = entry.checked != null ? entry.checked : catalogReady ? entry.published : entry.header;
        }
        var result = new LinkedHashMap<>(view.view(window));
        result.put("provided_range", entry.index.get("provided_range"));
        result.put("catalog_ready", catalogReady);
        result.put("verification", verified ? "ready" : "pending");
        if (!catalogReady) neutralDates(result, entry.index);
        return result;
    }

    private Scope scope(Key key, Stamp stamp, long now) throws IOException {
        synchronized (scopes) {
            var known = scopes.get(key);
            if (known != null && known.stamp.equals(stamp)) return known;
        }
        String relative = key.scope() + "/index.json";
        var index = jsonFile(LocalFileEvidence.checked(key.root(), "catalog/" + relative));
        index.putAll(CatalogManifest.dataset(relative, index));
        var loaded = new Scope(index, stamp, snapshot(key, index, List.of()), now);
        synchronized (scopes) {
            var known = scopes.get(key);
            if (known != null && known.stamp.equals(stamp)) return known;
            scopes.put(key, loaded);
            if (scopes.size() > MAX_SCOPES) remove(scopes.keySet().iterator().next());
        }
        return loaded;
    }

    private void startCatalogRead(Key key, Scope entry) {
        entry.loading = true;
        var previous = entry.published;
        try {
            catalogReads.execute(() -> {
                try {
                    var packages = descriptors(key, entry);
                    var prepared = previous != null && packages.equals(previous.rows())
                            ? previous : snapshot(key, entry.index, packages);
                    if (!entry.stamp.equals(stamp(key)) || updating(key)) return;
                    synchronized (entry) {
                        entry.refreshAfter = System.nanoTime() + CATALOG_TTL;
                        if (prepared != previous) {
                            entry.published = prepared;
                            entry.hashes = packages.stream().map(row -> (String) row.get("info_hash"))
                                    .filter(java.util.Objects::nonNull).collect(java.util.stream.Collectors.toUnmodifiableSet());
                            entry.checked = null;
                            startLocalRead(key, entry, receiving(key, entry));
                        }
                    }
                } catch (IOException | IllegalArgumentException error) {
                    synchronized (entry) { entry.retryAfter = System.nanoTime() + RETRY; }
                } finally {
                    synchronized (entry) { entry.loading = false; }
                }
            });
        } catch (RejectedExecutionException error) {
            entry.retryAfter = System.nanoTime() + RETRY;
            entry.loading = false;
        }
    }

    private Set<String> receiving(Key key, Scope entry) {
        var active = evidence.receiving(key.root());
        if (active.isEmpty()) return Set.of();
        return active.stream().filter(entry.hashes::contains).collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    private void startLocalRead(Key key, Scope entry, Set<String> receiving) {
        long now = System.nanoTime();
        if (entry.checking || now < entry.retryAfter) return;
        entry.checking = true;
        var published = entry.published;
        var previous = entry.checked;
        try {
            localReads.execute(() -> {
                try {
                    var rows = evidence.observe(key.root(), entry.index, published.rows());
                    var checked = rows.equals(published.rows()) ? published
                            : previous != null && rows.equals(previous.rows()) ? previous : snapshot(key, entry.index, rows);
                    synchronized (entry) {
                        if (entry.published == published) {
                            entry.checked = checked;
                            entry.receiving = receiving;
                            entry.checkAfter = System.nanoTime() + LOCAL_TTL;
                        }
                    }
                } catch (RuntimeException error) {
                    synchronized (entry) { entry.retryAfter = System.nanoTime() + RETRY; }
                } finally {
                    synchronized (entry) { entry.checking = false; }
                }
            });
        } catch (RejectedExecutionException error) {
            entry.retryAfter = System.nanoTime() + RETRY;
            entry.checking = false;
        }
    }

    private Snapshot snapshot(Key key, Map<String, Object> index, List<Map<String, Object>> rows) {
        return Snapshot.create(coverage.prepare(index, rows, key.root().toString(), key.today()), rows);
    }

    private List<Map<String, Object>> descriptors(Key key, Scope entry) throws IOException {
        if (updating(key)) throw new IOException("目录正在同步。");
        Path catalog = LocalFileEvidence.checked(key.root(), "catalog");
        Path directory = LocalFileEvidence.checked(key.root(), "catalog/" + key.scope());
        var paths = new ArrayList<Path>();
        Files.walkFileTree(directory, java.util.Set.of(), 3, new SimpleFileVisitor<>() {
            @Override public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) throws IOException {
                if (!dir.equals(dir.toRealPath())) return FileVisitResult.SKIP_SUBTREE;
                watch(dir, key, entry);
                return FileVisitResult.CONTINUE;
            }

            @Override public FileVisitResult visitFile(Path path, BasicFileAttributes attrs) {
                if (attrs.isRegularFile() && path.getFileName().toString().endsWith(".parquet.json")) paths.add(path);
                return FileVisitResult.CONTINUE;
            }
        });
        paths.sort(Comparator.comparing(path -> relative(catalog, path)));
        var rows = new ArrayList<Map<String, Object>>(paths.size());
        for (var path : paths) {
            try {
                String relative = relative(catalog, path);
                var row = jsonFile(path);
                row.putAll(CatalogManifest.parsePackage(Map.of("path", relative, "payload", row)));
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
        return Files.exists(key.root().resolve(".state/catalog/transaction.json"), LinkOption.NOFOLLOW_LINKS);
    }

    private static Stamp stamp(Key key) throws IOException {
        return new Stamp(fileStamp(key.root().resolve("catalog").resolve(key.scope()).resolve("index.json")),
                fileStamp(key.root().resolve("catalog/index.json")), fileStamp(key.root().resolve(".state/catalog")));
    }

    private static FileStamp fileStamp(Path path) throws IOException {
        try {
            var attrs = Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            return new FileStamp(attrs.fileKey(), attrs.size(), attrs.lastModifiedTime());
        } catch (NoSuchFileException error) {
            return null;
        }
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
            scopes.clear();
            directories.keySet().forEach(WatchKey::cancel);
            directories.clear();
        }
    }

    private void watch(Path dir, Key key, Scope entry) {
        if (watcher == null) return;
        synchronized (scopes) {
            if (scopes.get(key) != entry) return;
            try {
                var watched = dir.register(watcher, StandardWatchEventKinds.ENTRY_CREATE,
                        StandardWatchEventKinds.ENTRY_DELETE, StandardWatchEventKinds.ENTRY_MODIFY);
                directories.put(watched, key);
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
                var key = directories.get(changed);
                changed.pollEvents();
                if (key != null) remove(key);
            }
        }
    }

    private void remove(Key key) {
        scopes.remove(key);
        directories.entrySet().removeIf(item -> {
            if (!key.equals(item.getValue())) return false;
            item.getKey().cancel();
            return true;
        });
    }

    @PreDestroy void close() {
        catalogReads.shutdownNow();
        localReads.shutdownNow();
        if (watcher != null) {
            try { watcher.close(); } catch (IOException ignored) { }
        }
    }
}
