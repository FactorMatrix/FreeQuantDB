package org.freequantdb.modules.validation.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.modules.market.service.MinuteDayIndex;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.parquet.ArrowMarketOutput;
import org.freequantdb.infrastructure.parquet.MarketParquet;
import org.freequantdb.infrastructure.parquet.ParquetAccess;
import org.freequantdb.common.SdkOperation;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.apache.parquet.example.data.Group;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.regex.Pattern;

/** Scan physical market groups once, with at most one decoded trading day sent to a native hash adapter. */
@Service
public class MarketFileQualityService {
    private final ObjectMapper mapper;
    private final MinuteDayIndex minuteIndex;
    private final AsyncOperations jobs;
    private final ExecutorService readers = Executors.newFixedThreadPool(2);
    private final java.util.concurrent.ScheduledExecutorService reaper =
            Executors.newSingleThreadScheduledExecutor(r -> {
                var thread = new Thread(r, "fqdb-inspection-reaper");
                thread.setDaemon(true);
                return thread;
            });
    private boolean reaping;
    private final Map<String, Inspection> active = new ConcurrentHashMap<>();

    public MarketFileQualityService(ObjectMapper mapper, MinuteDayIndex minuteIndex, AsyncOperations jobs) {
        this.mapper = mapper;
        this.minuteIndex = minuteIndex;
        this.jobs = jobs;
    }

    @SdkOperation("file_quality.inspect")
    public CompletableFuture<Map<String,Object>> fileQualityInspect(Map<String, Object> args) {
        return jobs.io(readers, () -> inspect(mapper.convertValue(args, Request.class)));
    }

    @SdkOperation("file_quality.open")
    public CompletableFuture<Map<String,Object>> fileQualityOpen(Map<String, Object> args) {
        return jobs.io(readers, () -> open(mapper.convertValue(args, Request.class)));
    }

    @SdkOperation("file_quality.next")
    public CompletableFuture<Map<String,Object>> fileQualityNext(Map<String, Object> args) {
        return jobs.io(readers, () -> existing(args));
    }

    @SdkOperation("file_quality.close")
    public CompletableFuture<Map<String,Object>> fileQualityClose(Map<String, Object> args) {
        return jobs.io(readers, () -> {
            var inspection = active.remove((String)args.get("id"));
            if (inspection != null) inspection.close();
            return Map.of("closed", true);
        });
    }

    @PreDestroy void close() {
        reaper.shutdownNow();
        readers.shutdownNow();
        active.values().forEach(file -> {
            try { file.close(); }
            catch (IOException ignored) { }
        });
    }

    record Request(String path, String frequency, String timezone, Map<String, String> fields,
                   boolean sparse, Long rows, String first, String last, List<String> days,
                   Map<String, List<Integer>> groups, MarketDayQuality.Spec spec) {}

    private Map<String, Object> open(Request request) throws IOException {
        var file = new Inspection(request, minuteIndex);
        if (file.unindexed()) {
            file.close();
            return Map.of("unindexed", true);
        }
        String id = UUID.randomUUID().toString();
        synchronized (this) {
            if (!reaping) {
                reaper.scheduleWithFixedDelay(this::expire, 1, 1, java.util.concurrent.TimeUnit.MINUTES);
                reaping = true;
            }
            active.put(id, file);
        }
        return Map.of("id", id);
    }

    public Map<String,Object> inspectFile(Map<String,Object> args) throws IOException {
        return inspect(mapper.convertValue(args,Request.class));
    }

    private Map<String, Object> inspect(Request request) throws IOException {
        try (var file = new Inspection(request, minuteIndex)) {
            if (file.unindexed()) return Map.of("unindexed", true);
            Map<String, Object> result;
            do { result = file.next(null); }
            while (!Boolean.TRUE.equals(result.get("complete")));
            return result;
        }
    }

    private void expire() {
        long now = System.nanoTime();
        active.forEach((id, file) -> {
            synchronized (file) {
                if (now - file.lastUse < java.util.concurrent.TimeUnit.MINUTES.toNanos(10)) return;
                if (active.remove(id, file)) try { file.close(); }
                catch (IOException error) { error.printStackTrace(System.err); }
            }
        });
    }

    private Map<String, Object> existing(Map<String, Object> args) throws IOException {
        var file = active.get((String) args.get("id"));
        if (file == null) throw new IllegalArgumentException("Unknown market file inspection");
        synchronized (file) {
            try {
                var result = file.next(Path.of((String) args.get("output")));
                if (Boolean.TRUE.equals(result.get("complete")) && active.remove((String)args.get("id"), file))
                    file.close();
                return result;
            } finally {
                file.lastUse = System.nanoTime();
            }
        }
    }

    private record Bounds(MarketDayQuality.Key first, MarketDayQuality.Key last) {}
    private record Row(Group raw, MarketDayQuality.Key key) {}

    private static final class Inspection implements AutoCloseable {
        private final Request in;
        private final Path path;
        private final ParquetAccess.Stamp stamp;
        private final boolean daily;
        private final boolean sparseDaily;
        private final List<String> columns;
        private final MarketParquet file;
        private final Bounds[] bounds;
        private final Iterator<Map.Entry<String, List<Integer>>> indexed;
        private final Map<String, Boolean> knownSymbols = new HashMap<>();
        private final Map<String, Pattern> patterns;
        private final Map<String, Long> previousTimes = new HashMap<>();
        private final List<String> validated = new ArrayList<>();
        private long rows;
        private int physicalGroup;
        private MarketParquet.Scan cursor;
        private long cursorPosition;
        private Row pending;
        private MarketDayQuality.Key previousDaily;
        private boolean closed;
        private long lastUse = System.nanoTime();

        Inspection(Request request, MinuteDayIndex minuteIndex) throws IOException {
            in = request;
            path = Path.of(in.path());
            stamp = ParquetAccess.Stamp.read(path);
            daily = in.frequency().equals("1d");
            sparseDaily = in.sparse() && daily;
            columns = List.copyOf(in.fields().keySet());
            patterns = MarketDayQuality.patterns(in.spec());
            file = MarketParquet.open(path, in.fields(), in.timezone());
            bounds = sparseDaily || in.sparse() ? null : new Bounds[file.groups()];
            try {
                if (sparseDaily) indexed = null;
                else {
                    Map<String, List<Integer>> groups = in.sparse() ? sparseIndex(minuteIndex) : richIndex();
                    indexed = groups == null ? null : groups.entrySet().iterator();
                }
            } catch (IOException | RuntimeException error) {
                try { file.close(); }
                catch (IOException cleanup) { error.addSuppressed(cleanup); }
                throw error;
            }
        }

        boolean unindexed() { return !sparseDaily && indexed == null; }

        @SuppressWarnings("unchecked")
        private Map<String, List<Integer>> sparseIndex(MinuteDayIndex minuteIndex) throws IOException {
            String raw = file.minuteDays();
            if (raw == null) return null;
            var result = (Map<String, List<Integer>>) minuteIndex.decode(Map.of("raw", raw, "count", file.groups(), "first", in.first(), "last", in.last()));
            if (result.isEmpty()) throw new IOException("Observed trading dates must fall within the package period");
            return new TreeMap<>(result);
        }

        private Map<String, List<Integer>> richIndex() throws IOException {
            var covered = new HashSet<Integer>();
            for (var indexes : in.groups().values()) {
                for (int group : indexes) {
                    if (group < 0 || group >= file.groups() || !covered.add(group))
                        throw new IOException("Trading-day index must cover each row group exactly once");
                }
            }
            if (covered.size() != file.groups() || !in.groups().keySet().equals(Set.copyOf(in.days())))
                throw new IOException("Trading-day index must cover each row group exactly once");
            return new TreeMap<>(in.groups());
        }

        synchronized Map<String, Object> next(Path output) throws IOException {
            if (closed) throw new IllegalStateException("Market file inspection is closed");
            String day;
            List<Integer> groups;
            if (sparseDaily) {
                if (pending == null) pending = nextPhysicalDaily();
                if (pending == null) return finish();
                day = LocalDate.ofEpochDay(pending.key().time()).toString();
                if (day.compareTo(in.first()) < 0 || day.compareTo(in.last()) > 0)
                    throw new IOException("Observed trading dates must fall within the package period");
                groups = List.of();
            } else {
                if (!indexed.hasNext()) return finish();
                var index = indexed.next();
                day = index.getKey();
                groups = index.getValue();
            }
            var validation = new MarketDayQuality(day, daily, in.spec(), columns, knownSymbols, patterns);
            try (var arrow = output == null ? null : new ArrowMarketOutput(output, columns, in.fields(), in.timezone())) {
                if (arrow != null) arrow.project(columns);
                if (sparseDaily) scanDaily(day, validation, arrow);
                else scanGroups(groups, validation, arrow);
                var graded = validation.validate();
                validated.add(day);
                rows += validation.rows;
                if (arrow != null) arrow.finish();
                return Map.of("date", day, "rows", validation.rows, "plugins", graded.get("plugins"));
            }
        }

        private Row row(Group raw) throws IOException {
            if (raw.getFieldRepetitionCount(0) == 0) throw new IOException("missing required market field: instrument");
            if (raw.getFieldRepetitionCount(1) == 0) throw new IOException("missing required market field: " + columns.get(1));
            String instrument = raw.getString(0, 0);
            long time = daily ? raw.getInteger(1, 0) : raw.getLong(1, 0);
            return new Row(raw, new MarketDayQuality.Key(instrument, time));
        }

        private void scanGroups(List<Integer> groups, MarketDayQuality validation, ArrowMarketOutput arrow) throws IOException {
            for (int group : groups) {
                MarketDayQuality.Key first = null, last = null;
                try (var scan = file.scan(group, columns)) {
                    for (long i = 0; i < scan.size(); i++) {
                        var row = row(scan.next());
                        var key = row.key();
                        if (in.sparse() && !daily) {
                            var prior = previousTimes.put(key.symbol(), key.time());
                            if (prior != null && prior >= key.time())
                                throw new IOException("Duplicate or conflicting trading-day primary keys in minute Parquet");
                        }
                        if (last != null && MarketDayQuality.marketOrder(last, key, daily) >= 0 && !in.sparse())
                            throw new IOException("Physical market primary keys must be globally sorted and unique");
                        if (first == null) first = key;
                        last = key;
                        validation.add(row.raw(), key);
                        if (arrow != null) arrow.append(row.raw());
                    }
                }
                if (bounds != null && first != null) bounds[group] = new Bounds(first, last);
            }
        }

        private Row nextPhysicalDaily() throws IOException {
            while (cursor == null || cursorPosition == cursor.size()) {
                if (cursor != null) {
                    cursor.close();
                    cursor = null;
                }
                if (physicalGroup == file.groups()) return null;
                if (file.rows(physicalGroup) == 0) {
                    physicalGroup++;
                    continue;
                }
                cursor = file.scan(physicalGroup++, columns);
                cursorPosition = 0;
            }
            cursorPosition++;
            var row = row(cursor.next());
            if (previousDaily != null && MarketDayQuality.marketOrder(previousDaily, row.key(), true) >= 0)
                throw new IOException("Physical market primary keys must be globally sorted and unique");
            previousDaily = row.key();
            return row;
        }

        private void scanDaily(String day, MarketDayQuality validation, ArrowMarketOutput arrow) throws IOException {
            long epoch = LocalDate.parse(day).toEpochDay();
            while (pending != null && pending.key().time() == epoch) {
                validation.add(pending.raw(), pending.key());
                if (arrow != null) arrow.append(pending.raw());
                pending = nextPhysicalDaily();
            }
        }

        private Map<String, Object> finish() throws IOException {
            if (in.sparse() && validated.isEmpty())
                throw new IOException("Observed trading dates must fall within the package period");
            if (bounds != null) {
                MarketDayQuality.Key previous = null;
                for (var span : bounds) {
                    if (span == null) continue;
                    if (previous != null && MarketDayQuality.marketOrder(previous, span.first(), daily) >= 0)
                        throw new IOException("Physical market primary keys must be globally sorted and unique");
                    previous = span.last();
                }
            }
            if (in.rows() != null && rows != in.rows())
                throw new IOException("Manifest row count does not match physical market data");
            if (in.sparse()) {
                long physical = 0;
                for (int g = 0; g < file.groups(); g++) physical += file.rows(g);
                if (rows != physical) throw new IOException("Observed trading dates do not account for all physical rows");
            }
            if (!stamp.equals(ParquetAccess.Stamp.read(path)))
                throw new IOException("Parquet changed while it was being checked");
            return Map.of("complete", true, "rows", rows, "days", validated);
        }

        @Override public synchronized void close() throws IOException {
            if (closed) return;
            closed = true;
            try (file; var page = cursor) {
                // Close the active row group before closing the package.
            }
        }
    }
}
