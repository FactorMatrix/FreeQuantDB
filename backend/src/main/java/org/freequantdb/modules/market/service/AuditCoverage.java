package org.freequantdb.modules.market.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.modules.catalog.model.ArchiveRowIndex;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.parquet.ParquetAccess;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;

import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.schema.MessageType;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.*;

/** Grade published and local trading dates and count each selected physical Parquet group once. */
@Service
public class AuditCoverage {
    private final MinuteDayIndex minutes;
    private final AsyncOperations jobs;

    public AuditCoverage(MinuteDayIndex minutes, AsyncOperations jobs) {
        this.minutes = minutes;
        this.jobs = jobs;
    }

    @SdkOperation("quality.audit_coverage")
    public CompletableFuture<Map<String,Object>> auditCoverage(Map<String, Object> args) {
        return jobs.submit(() -> Map.of("result", coverage(args)));
    }

    public static Map<String, Object> map(Object raw) {
        if (!(raw instanceof Map<?, ?> m)) return Map.of();
        @SuppressWarnings("unchecked")
        var result = (Map<String, Object>) m;
        return result;
    }

    public static List<?> list(Object raw) {
        return raw instanceof Collection<?> c ? List.copyOf(c) : List.of();
    }

    public static List<String> strings(Object raw) {
        return list(raw).stream().map(String.class::cast).toList();
    }

    public Map<String, Object> coverage(Map<String, Object> args) {
        var observations = map(args.get("observed"));
        var known = list(args.get("published")).stream().map(AuditCoverage::map).toList();
        var local = list(args.get("local")).stream().map(AuditCoverage::map).toList();
        var schema = map(args.get("schema"));
        String frequency = (String) args.get("frequency");
        var calendar = schema.get("calendar") instanceof List<?> cal
                ? strings(cal)
                : strings(map(schema.get("calendars")).get(frequency));
        var audit =
                new MarketCoverage.Audit(
                        (String) args.get("start"),
                        (String) args.get("end"),
                        facts(known, observations),
                        facts(local, observations),
                        new TreeSet<>(calendar));
        var result = new LinkedHashMap<>(map(MarketCoverage.coverage(audit)));
        var sourceByDay = map(result.remove("sources"));
        var instruments = map(schema.get("instruments"));
        var requested = new LinkedHashMap<String, Set<String>>();
        sourceByDay.forEach(
                (day, id) -> {
                    if (id instanceof String hash && !map(instruments.get(day)).isEmpty())
                        requested.computeIfAbsent(hash, ignored -> new LinkedHashSet<>()).add(day);
                });
        var counts = new HashMap<String, Map<String, Long>>();
        if (Boolean.TRUE.equals(args.get("deep")) && args.get("root") instanceof String base) {
            for (var entry : local) {
                var days = requested.get(entry.get("info_hash"));
                if (days == null) continue;
                try {
                    Path path =
                            LocalFileEvidence.readable(Path.of(base), (String) entry.get("file"));
                    counts.putAll(count(path, entry, days));
                } catch (IOException | RuntimeException unavailable) {
                    /* Keep unobserved counts pending for this file. */
                }
            }
        }
        var rows = new ArrayList<MarketCoverage.Record>();
        var output = new ArrayList<>();
        sourceByDay.forEach(
                (date, id) -> {
                    var declared = map(instruments.get(date));
                    if (declared.isEmpty())
                        rows.add(new MarketCoverage.Record(date, null, null, null, false));
                    var seen = counts.get(date);
                    declared.forEach(
                            (symbol, spec) -> {
                                rows.add(
                                        new MarketCoverage.Record(
                                                date,
                                                symbol,
                                                map(spec),
                                                seen == null ? null : seen.getOrDefault(symbol, 0L),
                                                false));
                                if (rows.size() >= 1024) flush(rows, output);
                            });
                    if (rows.size() >= 1024) flush(rows, output);
                });
        flush(rows, output);
        result.put("instruments", output);
        return result;
    }

    private static List<MarketCoverage.Entry> facts(
            List<Map<String, Object>> entries, Map<String, Object> observations) {
        return entries.stream()
                .map(
                        entry -> {
                            String id = (String) entry.get("info_hash");
                            var days = strings(entry.get("trading_days"));
                            return new MarketCoverage.Entry(
                                    (String) entry.get("period"),
                                    id,
                                    days.isEmpty() ? strings(observations.get(id)) : days,
                                    Integer.valueOf(2).equals(entry.get("schema_version")),
                                    observations.containsKey(id));
                        })
                .toList();
    }

    private static void flush(List<MarketCoverage.Record> rows, List<Object> output) {
        if (rows.isEmpty()) return;
        output.addAll((List<?>) MarketCoverage.grade(new MarketCoverage.Records(rows), false));
        rows.clear();
    }

    private Map<String, Map<String, Long>> count(
            Path file, Map<String, Object> entry, Set<String> days) throws IOException {
        var result = new HashMap<String, Map<String, Long>>();
        try (var reader = ParquetAccess.open(file)) {
            boolean sparse = Integer.valueOf(2).equals(entry.get("schema_version"));
            boolean dailyColumn = sparse && ("1d".equals(entry.get("frequency"))
                    || (entry.get("scope") instanceof String s && s.endsWith("/1d")));
            var dayByGroup = new HashMap<Integer, String>();
            var slicesByGroup = new HashMap<Integer, List<Map.Entry<String, ArchiveRowIndex.GroupSlice>>>();
            var epochs = new TreeMap<Integer, Map<String, Long>>();
            if (ArchiveRowIndex.hasExplicitRowOrder(entry)) {
                var groupCounts = new ArrayList<Long>(reader.getRowGroups().size());
                long totalRows = 0;
                for (var block : reader.getRowGroups()) {
                    long rc = block.getRowCount();
                    groupCounts.add(rc);
                    totalRows += rc;
                }
                var spans = ArchiveRowIndex.resolveRowSpans(entry, totalRows);
                for (String day : days) {
                    var daySlices = ArchiveRowIndex.slicesForDays(spans, Set.of(day), groupCounts);
                    if (daySlices.isEmpty()) continue;
                    result.put(day, new HashMap<>());
                    for (var slice : daySlices) {
                        slicesByGroup.computeIfAbsent(slice.group(), ignored -> new ArrayList<>())
                                .add(Map.entry(day, slice));
                    }
                }
                dailyColumn = false;
            } else if (dailyColumn) {
                for (String day : days) {
                    var counts = new HashMap<String, Long>();
                    epochs.put(Math.toIntExact(LocalDate.parse(day).toEpochDay()), counts);
                    result.put(day, counts);
                }
            } else {
                var groups = map(entry.get("day_groups"));
                if (sparse) {
                    var raw =
                            reader.getFileMetaData()
                                    .getKeyValueMetaData()
                                    .get("fqdb.trading_day_row_groups.v1");
                    if (raw == null) return result;
                    groups =
                            map(
                                    minutes.decode(Map.of(
                                                    "raw",
                                                    raw,
                                                    "count",
                                                    reader.getRowGroups().size(),
                                                    "first",
                                                    entry.get("start_date"),
                                                    "last",
                                                    entry.get("end_date"))));
                }
                for (String day : days) {
                    if (!groups.containsKey(day)) continue;
                    result.put(day, new HashMap<>());
                    for (Object group : list(groups.get(day)))
                        dayByGroup.put(((Number) group).intValue(), day);
                }
            }
            var full = reader.getFileMetaData().getSchema();
            var projection =
                    dailyColumn
                            ? new MessageType(
                                    full.getName(),
                                    full.getType("instrument"),
                                    full.getType("trading_date"))
                            : new MessageType(full.getName(), full.getType("instrument"));
            reader.setRequestedSchema(projection);
            var columns = new ColumnIOFactory().getColumnIO(projection, full, true);
            for (int i = 0; i < reader.getRowGroups().size(); i++) {
                String day = dayByGroup.get(i);
                var groupSliceEntries = slicesByGroup.get(i);
                if ((!dailyColumn && day == null && groupSliceEntries == null)
                        || reader.getRowGroups().get(i).getRowCount() == 0) continue;
                if (groupSliceEntries != null) {
                    try (var pages = reader.readRowGroup(i)) {
                        var records =
                                columns.getRecordReader(pages, new GroupRecordConverter(projection));
                        int groupRows = Math.toIntExact(pages.getRowCount());
                        String[] rowOwners = new String[groupRows];
                        for (var ownerSlice : groupSliceEntries) {
                            var s = ownerSlice.getValue();
                            int start = Math.toIntExact(s.localStart());
                            int end = Math.toIntExact(s.localStart() + s.rowCount());
                            java.util.Arrays.fill(rowOwners, start, end, ownerSlice.getKey());
                        }
                        for (int n = 0; n < groupRows; n++) {
                            var row = records.read();
                            String owner = rowOwners[n];
                            if (owner == null || row.getFieldRepetitionCount(0) == 0) continue;
                            result.get(owner).merge(row.getValueToString(0, 0), 1L, Long::sum);
                        }
                    }
                    continue;
                }
                if (dailyColumn) {
                    var stats =
                            reader.getRowGroups()
                                    .get(i)
                                    .getColumns()
                                    .get(full.getFieldIndex("trading_date"))
                                    .getStatistics();
                    if (stats != null
                            && stats.genericGetMin() instanceof Integer first
                            && stats.genericGetMax() instanceof Integer last) {
                        Integer wanted = epochs.ceilingKey(first);
                        if (wanted == null || wanted > last) continue;
                    }
                }
                try (var pages = reader.readRowGroup(i)) {
                    var records =
                            columns.getRecordReader(pages, new GroupRecordConverter(projection));
                    for (long n = 0; n < pages.getRowCount(); n++) {
                        var row = records.read();
                        if (row.getFieldRepetitionCount(0) == 0) continue;
                        Map<String, Long> perSymbol;
                        if (dailyColumn) {
                            if (row.getFieldRepetitionCount(1) == 0) continue;
                            perSymbol = epochs.get(row.getInteger(1, 0));
                        } else perSymbol = result.get(day);
                        if (perSymbol != null)
                            perSymbol.merge(row.getValueToString(0, 0), 1L, Long::sum);
                    }
                }
            }
        }
        return result;
    }
}
