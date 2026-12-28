package org.freequantdb.modules.query.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.modules.catalog.model.ArchiveRowIndex;
import org.freequantdb.infrastructure.parquet.ArrowMarketOutput;
import org.freequantdb.infrastructure.parquet.MarketOutput;
import org.freequantdb.infrastructure.parquet.MarketParquet;
import org.freequantdb.modules.market.service.MarketCoverage;
import org.freequantdb.modules.market.service.MinuteDayIndex;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.common.SdkOperation;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.apache.parquet.example.data.Group;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Project and filter verified native market packages, independently of the BT workers. */
@Service
public class MarketReadService {
    private final ObjectMapper mapper;
    private final MinuteDayIndex minuteIndex;
    private final AsyncOperations jobs;
    private final ExecutorService readers = Executors.newFixedThreadPool(2);

    public MarketReadService(ObjectMapper mapper, MinuteDayIndex minuteIndex, AsyncOperations jobs) {
        this.mapper = mapper;
        this.minuteIndex = minuteIndex;
        this.jobs = jobs;
    }

    @SdkOperation("market.parquet_groups")
    public CompletableFuture<Map<String,Object>> parquetGroups(Map<String, Object> args) {
        return jobs.io(readers, () -> groups(mapper.convertValue(args, GroupsRequest.class)));
    }

    @SdkOperation("market.parquet_read")
    public CompletableFuture<Map<String,Object>> parquetRead(Map<String, Object> args) {
        return jobs.io(readers, () -> read(mapper.convertValue(args, ReadRequest.class)));
    }

    @PreDestroy void close() { readers.shutdownNow(); }

    public record GroupsRequest(String path, Map<String, String> fields, String timezone, String frequency,
                         String first, String last, String from, String to,
                         Map<String, Object> descriptor) {
        public GroupsRequest(String path, Map<String, String> fields, String timezone, String frequency,
                             String first, String last, String from, String to) {
            this(path, fields, timezone, frequency, first, last, from, to, null);
        }
    }

    public Map<String, Object> groups(GroupsRequest in) throws IOException {
        try (var file = MarketParquet.open(Path.of(in.path()), in.fields(), in.timezone())) {
            var counts = file.groupRowCounts();
            long totalRows = 0;
            for (long c : counts) totalRows += c;
            if (ArchiveRowIndex.hasExplicitRowOrder(in.descriptor())) {
                NavigableMap<String, List<ArchiveRowIndex.RowSpan>> spans;
                try {
                    spans = ArchiveRowIndex.resolveRowSpans(in.descriptor(), totalRows);
                } catch (IllegalArgumentException malformed) {
                    throw new IOException(malformed.getMessage(), malformed);
                }
                var aligned = ArchiveRowIndex.alignedRowGroups(spans, counts);
                if (aligned != null) {
                    var selected = new java.util.TreeMap<String, List<Integer>>();
                    aligned.forEach((day, indexes) -> {
                        if (in.from().compareTo(day) <= 0 && day.compareTo(in.to()) <= 0) {
                            selected.put(day, indexes);
                        }
                    });
                    return Map.of("groups", selected, "row_order",
                            ArchiveRowIndex.usesDailyRowsOrder(in.descriptor()) ? "daily_rows" : "row_date_runs");
                }
                var groupsByDay = new java.util.TreeMap<String, List<Integer>>();
                var slicesByDay = new java.util.TreeMap<String, List<ArchiveRowIndex.GroupSlice>>();
                for (String day : spans.keySet()) {
                    if (in.from().compareTo(day) <= 0 && day.compareTo(in.to()) <= 0) {
                        var daySlices = ArchiveRowIndex.slicesForDays(spans, Set.of(day), counts);
                        if (!daySlices.isEmpty()) {
                            slicesByDay.put(day, daySlices);
                            var distinct = new LinkedHashSet<Integer>();
                            for (var slice : daySlices) distinct.add(slice.group());
                            groupsByDay.put(day, List.copyOf(distinct));
                        }
                    }
                }
                return Map.of("groups", groupsByDay, "slices", slicesByDay, "row_order",
                        ArchiveRowIndex.usesDailyRowsOrder(in.descriptor()) ? "daily_rows" : "row_date_runs");
            }
            if (in.frequency().equals("1d")) return Map.of("groups", file.dailyGroups(in.from(), in.to()));
            String raw = file.minuteDays();
            if (raw == null) return Map.of("unindexed", true);
            Object decoded;
            try {
                decoded = minuteIndex.decode(Map.of("raw", raw, "count", file.groups(), "first", in.first(), "last", in.last()));
            } catch (IllegalArgumentException malformed) {
                throw new IOException(malformed.getMessage(), malformed);
            }
            var selected = new java.util.TreeMap<String, Object>();
            ((Map<?, ?>) decoded).forEach((d, indexes) -> {
                String day = (String) d;
                if (in.from().compareTo(day) <= 0 && day.compareTo(in.to()) <= 0) selected.put(day, indexes);
            });
            return Map.of("groups", selected);
        }
    }

    record TradingDay(String date, String path, String file, List<Integer> groups, boolean sparse,
                      Map<String, Map<String, Object>> declared,
                      List<ArchiveRowIndex.GroupSlice> slices) {
        TradingDay(String date, String path, String file, List<Integer> groups, boolean sparse,
                   Map<String, Map<String, Object>> declared) {
            this(date, path, file, groups, sparse, declared, null);
        }
    }

    record ReadRequest(List<TradingDay> days, String frequency, Map<String, String> fields, String timezone,
                       List<String> selected, List<String> symbols, boolean all, boolean partial,
                       Long startTime, Long endTime, Long limit, long offset, String output) {}

    Map<String, Object> read(ReadRequest in) throws IOException {
        return read(in, null);
    }

    Map<String,Object> read(ReadRequest in, Boolean csv) throws IOException {
        return read(in, csv, 0);
    }

    Map<String,Object> read(ReadRequest in, Boolean csv, int recordLimit) throws IOException {
        boolean daily = in.frequency().equals("1d");
        String time = daily ? "trading_date" : "datetime";
        boolean fast = in.all() && in.limit() != null;
        boolean timeFilter = in.startTime() != null || in.endTime() != null;
        var projected = new LinkedHashSet<>(in.selected());
        if (!fast) {
            projected.add("instrument");
            projected.add(time);
        }
        var selected = List.copyOf(projected);
        var output = in.selected();
        var state = new ReadState(in, daily, fast, recordLimit > 0);

        try (MarketOutput arrow = csv == null ? new ArrowMarketOutput(Path.of(in.output()), output, in.fields(), in.timezone())
                : new MarketPageOutput(in, csv, recordLimit);
             var sources = new SourceReader(in.fields(), in.timezone())) {
            for (var day : in.days().stream().sorted(Comparator.comparing(TradingDay::date)).toList()) {
                var file = sources.open(day.path());
                long epoch = LocalDate.parse(day.date()).toEpochDay();
                validateGroups(day, file);
                var counts = new HashMap<String, Long>();
                var seen = new HashSet<String>();
                if (day.slices() != null) {
                    var sliceByGroup = new LinkedHashMap<Integer, List<ArchiveRowIndex.GroupSlice>>();
                    for (var slice : day.slices()) {
                        if (slice.group() < 0 || slice.group() >= file.groups()) {
                            throw new IOException("Invalid slice row group: " + day.file() + ", " + day.date());
                        }
                        sliceByGroup.computeIfAbsent(slice.group(), ignored -> new ArrayList<>()).add(slice);
                    }
                    for (var entry : sliceByGroup.entrySet()) {
                        int group = entry.getKey();
                        if (!file.matchInstrument(group, state.symbols)) continue;
                        var groupSlices = entry.getValue();
                        boolean wholeGroup = groupSlices.size() == 1
                                && groupSlices.get(0).localStart() == 0
                                && groupSlices.get(0).rowCount() == file.rows(group);
                        boolean filterDay = day.sparse() && daily && !file.oneDay(group, epoch);
                        if (wholeGroup && fast && !filterDay && !timeFilter && state.offset >= file.rows(group)) {
                            state.offset -= file.rows(group);
                            continue;
                        }
                        var projection = new LinkedHashSet<>(selected);
                        if (filterDay || timeFilter) projection.add(time);
                        var columns = List.copyOf(projection);
                        arrow.project(columns);
                        int timeColumn = columns.indexOf(time), instrument = columns.indexOf("instrument");
                        boolean[] keep = wholeGroup ? null : ArchiveRowIndex.groupMask(groupSlices, Math.toIntExact(file.rows(group)));
                        try (var scan = file.scan(group, columns)) {
                            state.groupsRead++;
                            for (long i = 0; i < scan.size(); i++) {
                                var row = scan.next();
                                if (keep != null && !keep[(int) i]) continue;
                                state.rowsRead++;
                                if (state.accept(row, day, epoch, timeColumn, instrument, filterDay, seen, counts, arrow))
                                    break;
                            }
                        }
                        if (fast && state.hasMore) break;
                    }
                    if (!fast) state.audit(day, counts);
                    if (fast && state.hasMore) break;
                    continue;
                }
                for (int group : day.groups()) {
                    if (!file.matchInstrument(group, state.symbols)) continue;
                    boolean filterDay = day.sparse() && daily && !file.oneDay(group, epoch);
                    if (fast && !filterDay && !timeFilter && state.offset >= file.rows(group)) {
                        state.offset -= file.rows(group);
                        continue;
                    }
                    var projection = new LinkedHashSet<>(selected);
                    if (filterDay || timeFilter) projection.add(time);
                    var columns = List.copyOf(projection);
                    arrow.project(columns);
                    int timeColumn = columns.indexOf(time), instrument = columns.indexOf("instrument");
                    var key = new GroupKey(day.path(), group);
                    if (filterDay && state.uses.getOrDefault(key, 0) > 1) {
                        var rows = state.mixed.get(key);
                        if (rows == null) {
                            rows = new HashMap<>();
                            try (var scan = file.scan(group, columns)) {
                                state.groupsRead++;
                                for (long i = 0; i < scan.size(); i++) {
                                    var row = scan.next();
                                    state.rowsRead++;
                                    int actual = row.getInteger(timeColumn, 0);
                                    rows.computeIfAbsent(actual, d -> new ArrayList<>()).add(row);
                                }
                            }
                            state.mixed.put(key, rows);
                        }
                    }
                    var mixed = state.mixed.get(key);
                    if (mixed != null) {
                        for (Group row : mixed.getOrDefault((int) epoch, List.of())) {
                            if (state.accept(row, day, epoch, timeColumn, instrument, false, seen, counts, arrow)) break;
                        }
                        if (state.uses.merge(key, -1, Integer::sum) == 0) state.mixed.remove(key);
                    } else {
                        try (var scan = file.scan(group, columns)) {
                            state.groupsRead++;
                            for (long i = 0; i < scan.size(); i++) {
                                state.rowsRead++;
                                if (state.accept(scan.next(), day, epoch, timeColumn, instrument, filterDay, seen, counts, arrow))
                                    break;
                            }
                        }
                    }
                    if (fast && state.hasMore) break;
                }
                if (!fast) state.audit(day, counts);
                if (fast && state.hasMore) break;
            }
            arrow.finish();
            var metadata = state.report();
            boolean reorder = state.order != null && state.order.write(Path.of(in.output()).resolveSibling("order.i64"));
            var result = new java.util.LinkedHashMap<String,Object>(Map.of("hasMore", state.hasMore, "metadata", metadata, "groupsRead", state.groupsRead,
                    "filesOpened", sources.opens, "projection", output, "rowsRead", state.rowsRead,
                    "reorder", reorder));
            if (arrow instanceof MarketPageOutput page) {
                result.put("records", page.records);
                if (recordLimit > 0) {
                    result.put("total_rows", state.rows);
                    result.put("dtypes", page.dtypes());
                }
            }
            return result;
        }
    }

    private static void validateGroups(TradingDay day, MarketParquet file) throws IOException {
        if (day.groups() != null && !day.groups().isEmpty() && new HashSet<>(day.groups()).size() == day.groups().size()
                && day.groups().stream().allMatch(group -> group != null && group >= 0 && group < file.groups())) return;
        throw new IOException("Missing or invalid trading-day row-group index: " + day.file() + ", " + day.date());
    }

    record GroupKey(String path, int group) {}

    static final class ReadState {
        final ReadRequest in;
        final boolean daily;
        final boolean fast;
        final TreeSet<String> symbols;
        final Set<String> symbolFilter;
        final MarketRowOrder order;
        final List<MarketCoverage.Record> auditRows = new ArrayList<>();
        final List<Map<String, Object>> gaps = new ArrayList<>(), legal = new ArrayList<>(), uncertain = new ArrayList<>();
        final Map<String, Long> lastTimes = new HashMap<>();
        final Set<String> observed = new HashSet<>();
        final Map<GroupKey, Integer> uses = new HashMap<>();
        final Map<GroupKey, Map<Integer, List<Group>>> mixed = new HashMap<>();
        long offset;
        long rows;
        long rowsRead;
        boolean hasMore;
        int groupsRead;

        ReadState(ReadRequest in, boolean daily, boolean fast, boolean records) {
            this.in = in;
            this.daily = daily;
            this.fast = fast;
            symbols = new TreeSet<>(in.symbols());
            symbolFilter = Set.copyOf(in.symbols());
            order = !records && in.limit() == null && (in.all() || symbols.size() > 1) ? new MarketRowOrder() : null;
            offset = in.limit() == null ? 0 : in.offset();
            if (daily) {
                for (var day : in.days()) {
                    if (day.sparse() && day.groups() != null) {
                        for (int group : day.groups()) uses.merge(new GroupKey(day.path(), group), 1, Integer::sum);
                    }
                }
            }
        }

        boolean accept(Group row, TradingDay day, long epoch, int timeColumn, int instrument, boolean filterDay,
                       Set<String> seen, Map<String, Long> counts, MarketOutput arrow) throws IOException {
            if (filterDay && (row.getFieldRepetitionCount(timeColumn) == 0 || row.getInteger(timeColumn, 0) != epoch))
                return false;
            long stamp = 0;
            String symbol = null;
            if (!fast) {
                symbol = row.getFieldRepetitionCount(instrument) == 0 ? "" : row.getString(instrument, 0);
                if (!symbolFilter.isEmpty() && !symbolFilter.contains(symbol)) return false;
                if (symbol.isEmpty()) throw new IOException("Missing instrument in physical Parquet rows");
                if (daily) {
                    if (row.getFieldRepetitionCount(timeColumn) == 0 || row.getInteger(timeColumn, 0) != epoch)
                        throw new IOException("Trading-day index contradicts physical rows: " + day.file() + ", " + day.date());
                    if (!seen.add(symbol))
                        throw new IOException("Duplicate trading-day primary keys in " + day.file() + ", " + day.date());
                } else {
                    if (row.getFieldRepetitionCount(timeColumn) == 0)
                        throw new IOException("Missing timestamp in physical Parquet rows");
                    stamp = row.getLong(timeColumn, 0);
                    Long prior = lastTimes.put(symbol, stamp);
                    if (prior != null && stamp <= prior)
                        throw new IOException("Duplicate or conflicting trading-day primary keys for " + symbol
                                + "; inspect source date assignments");
                }
                if (!symbols.isEmpty() || !day.declared().isEmpty()) counts.merge(symbol, 1L, Long::sum);
            }
            if (in.startTime() != null || in.endTime() != null) {
                if (fast) {
                    if (row.getFieldRepetitionCount(timeColumn) == 0) return false;
                    stamp = row.getLong(timeColumn, 0);
                }
                if ((in.startTime() != null && stamp < in.startTime()) || (in.endTime() != null && stamp > in.endTime()))
                    return false;
            }
            if (offset > 0) {
                offset--;
                return false;
            }
            if (in.limit() != null && rows == in.limit()) {
                hasMore = true;
                return fast;
            }
            if (arrow instanceof MarketPageOutput page) page.append(row, symbol);
            else arrow.append(row);
            if (order != null) order.add(symbol, rows);
            rows++;
            return false;
        }

        void audit(TradingDay day, Map<String, Long> counts) {
            if (!symbols.isEmpty()) observed.addAll(counts.keySet());
            for (String symbol : in.all() ? day.declared().keySet() : in.symbols()) {
                auditRows.add(new MarketCoverage.Record(day.date(), symbol, day.declared().get(symbol),
                        counts.getOrDefault(symbol, 0L), day.sparse()));
                if (auditRows.size() == 2048) flushAudit();
            }
        }

        @SuppressWarnings("unchecked")
        private void flushAudit() {
            if (auditRows.isEmpty()) return;
            var items = (Map<String, List<Map<String, Object>>>)
                    MarketCoverage.grade(new MarketCoverage.Records(auditRows), true);
            gaps.addAll(items.get("gaps"));
            legal.addAll(items.get("legal"));
            uncertain.addAll(items.get("uncertain"));
            auditRows.clear();
        }

        Map<String, Object> report() throws IOException {
            if (fast) return Map.of("record_audit", "not_run");
            flushAudit();
            var legalDays = new HashMap<String, Long>();
            for (var item : legal) legalDays.merge((String) item.get("instrument"), 1L, Long::sum);
            var absent = in.symbols().stream().filter(s ->
                    !observed.contains(s) && legalDays.getOrDefault(s, 0L) != in.days().size()).toList();
            if ((!gaps.isEmpty() || !absent.isEmpty()) && !in.partial())
                throw new IOException("Record gaps=" + gaps + "; no local records for=" + absent + "; inspect check report");
            return Map.of("record_gaps", gaps, "legal_absences", legal, "unconfirmed_records", uncertain);
        }
    }

    private static final class SourceReader implements AutoCloseable {
        private final Map<String, String> fields;
        private final String timezone;
        private String path;
        private MarketParquet file;
        private int opens;

        SourceReader(Map<String, String> fields, String timezone) { this.fields = fields; this.timezone = timezone; }

        MarketParquet open(String next) throws IOException {
            if (!Objects.equals(path, next)) {
                close();
                try {
                    file = MarketParquet.open(Path.of(next), fields, timezone);
                } catch (IOException | RuntimeException error) {
                    throw new IOException("Invalid Parquet package " + next + ": " + error.getMessage()
                            + "; run check explicitly", error);
                }
                opens++;
                path = next;
            }
            return file;
        }

        @Override public void close() throws IOException {
            if (file == null) return;
            file.close();
            file = null;
        }
    }
}
