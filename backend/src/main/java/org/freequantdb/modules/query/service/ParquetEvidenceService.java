package org.freequantdb.modules.query.service;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.parquet.ParquetAccess;
import org.freequantdb.infrastructure.parquet.ParquetJson;
import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.publication.service.PublicationInputs;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Read local package evidence once, projecting only the two keys for a deep inspection. */
@Service
public class ParquetEvidenceService implements ManagementDomain {
    private final ObjectMapper mapper;
    private final AsyncOperations jobs;
    private final MinuteDayIndex minuteIndex;
    private final PublicationInputs publication;
    private final ExecutorService readers = Executors.newFixedThreadPool(2);

    public ParquetEvidenceService(ObjectMapper mapper, AsyncOperations jobs, MinuteDayIndex minuteIndex,
                                  PublicationInputs publication) {
        this.mapper = mapper;
        this.jobs = jobs;
        this.minuteIndex = minuteIndex;
        this.publication = publication;
    }

    @Override
    public Set<String> operations() { return Set.of("parquet.evidence", "parquet.statistics"); }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        return jobs.submit(readers, () -> {
            try {
                var request = mapper.convertValue(args, Request.class);
                return operation.equals("parquet.evidence") ? inspect(request) : statistics(request);
            } catch (IOException error) {
                throw new UncheckedIOException(error.getMessage(), error);
            }
        });
    }

    @PreDestroy void close() { readers.shutdownNow(); }

    record Request(String path, List<String> fields, String instrument, String time, boolean deep, boolean minute,
                   String first, String last) {}

    public Map<String, Object> inspectLight(Path path, List<String> fields, String instrument, String time)
            throws IOException {
        return inspect(new Request(path.toString(), fields, instrument, time, false, false, null, null));
    }

    public Map<String, Object> inspect(Path path, List<String> fields, String instrument, String time,
                                       boolean deep, boolean minute, String first, String last) throws IOException {
        return inspect(new Request(path.toString(), fields, instrument, time, deep, minute, first, last));
    }

    /** Recover counts from the immutable footer when a pre-existing publication has no receipt. */
    public static Map<String, Long> rowsByDay(Path file, Map<String, Object> groups) throws IOException {
        try (var reader = ParquetAccess.open(file)) {
            var blocks = reader.getRowGroups();
            var counts = new TreeMap<String, Long>();
            for (var day : groups.entrySet()) {
                long count = 0;
                for (Object group : (List<?>) day.getValue())
                    count += blocks.get(((Number) group).intValue()).getRowCount();
                counts.put(day.getKey(), count);
            }
            return counts;
        }
    }

    private Map<String, Object> inspect(Request in) throws IOException {
        try (var reader = ParquetAccess.open(Path.of(in.path()))) {
            var physical = reader.getFileMetaData().getSchema();
            var names = physical.getFields().stream().map(Type::getName).toList();
            var observed = new LinkedHashMap<String, Object>();
            observed.put("fields", names);
            observed.put("rows", reader.getRecordCount());

            String report = null;
            try {
                var arrow = ParquetAccess.arrowFields(reader.getFileMetaData());
                if (names.equals(in.fields())) {
                    validate(in, physical, names, arrow);
                }
                if (in.deep() && names.contains(in.instrument()) && names.contains(in.time()))
                    observed.putAll(coverage(reader, physical, arrow, in, false).evidence());
            } catch (IOException | RuntimeException error) {
                report = error.getMessage();
            }
            var result = new LinkedHashMap<String, Object>();
            result.put("observed", observed);
            result.put("coverage_error", report);
            return result;
        }
    }

    private void validate(Request in, MessageType physical, List<String> names, Map<String, Field> arrow) {
        publication.handle("publication.schema", Map.of("expected", in.fields(), "actual", names,
                "strings", physical.containsField(in.instrument())
                        && ParquetAccess.stringKey(physical.getType(in.instrument()), arrow.get(in.instrument())),
                "dates", physical.containsField(in.time()) && ParquetAccess.timeKey(physical.getType(in.time()), arrow.get(in.time()))));
    }

    public Map<String,Object> statistics(Path path, List<String> fields, String instrument, String time, boolean minute)
            throws IOException {
        return statistics(new Request(path.toString(), fields, instrument, time, true, minute, "0001-01-01", "9999-12-31"));
    }

    private Map<String, Object> statistics(Request in) throws IOException {
        try (var reader = ParquetAccess.open(Path.of(in.path()))) {
            var physical = reader.getFileMetaData().getSchema();
            var names = physical.getFields().stream().map(Type::getName).toList();
            var arrow = ParquetAccess.arrowFields(reader.getFileMetaData());
            validate(in, physical, names, arrow);
            var scan = coverage(reader, physical, arrow, in, true);
            var stats = publication.handle("publication.statistics", Map.of(
                    "counts", scan.counts(), "empty_instrument", scan.emptyKey(), "instruments", scan.instruments(),
                    "rows", reader.getRecordCount()));
            return Map.of("statistics", stats, "counts", scan.counts());
        }
    }

    private record Coverage(int instruments, boolean emptyKey, TreeMap<String, Long> counts) {
        Map<String, Object> evidence() {
            if (instruments == 0) throw new IllegalArgumentException("Parquet contains no usable instrument keys");
            if (counts.isEmpty()) return Map.of("instruments", instruments);
            return Map.of("instruments", instruments, "trading_days", counts.size(),
                    "start_date", counts.firstKey(), "end_date", counts.lastKey());
        }
    }

    private Coverage coverage(ParquetFileReader reader, MessageType physical, Map<String, Field> arrow,
                              Request in, boolean publishing) throws IOException {
        var counts = new TreeMap<String, Long>();
        if (in.minute()) {
            String raw = reader.getFileMetaData().getKeyValueMetaData().get("fqdb.trading_day_row_groups.v1");
            if (raw == null && publishing) throw new IOException("Minute Parquet requires a trading-day row-group index");
            if (raw != null) {
                var decoded = (Map<?, ?>) minuteIndex.handle("minute_index.decode", Map.of(
                        "raw", raw, "count", reader.getRowGroups().size(), "first", in.first(), "last", in.last()));
                decoded.forEach((day, indexes) -> {
                    long rows = ((List<?>) indexes).stream()
                            .mapToLong(index -> reader.getRowGroups().get(((Number) index).intValue()).getRowCount()).sum();
                    counts.put((String) day, rows);
                });
            }
        }
        Type instrument = physical.getType(in.instrument()), time = physical.getType(in.time());
        var projection = new MessageType(physical.getName(),
                in.minute() && !publishing ? List.of(instrument) : List.of(instrument, time));
        reader.setRequestedSchema(projection);
        var columns = new ColumnIOFactory().getColumnIO(projection, physical, true);
        var symbolSet = new HashSet<String>();
        var stamp = time.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation t ? t : null;
        ZoneId zone = stamp == null ? null : ParquetJson.zone(arrow.get(in.time()), stamp);
        for (int group = 0; group < reader.getRowGroups().size(); group++) {
            if (reader.getRowGroups().get(group).getRowCount() == 0) continue;
            try (var pages = reader.readRowGroup(group)) {
                var records = columns.getRecordReader(pages, new GroupRecordConverter(projection));
                for (long i = 0; i < pages.getRowCount(); i++) {
                    var row = records.read();
                    boolean present = row.getFieldRepetitionCount(0) != 0;
                    if (publishing && (!present || row.getFieldRepetitionCount(1) == 0))
                        throw new IOException("Instrument and time fields must not contain nulls");
                    String symbol = present ? row.getValueToString(0, 0) : "";
                    if (!publishing && symbol.isEmpty()) throw new IOException("Parquet contains an empty instrument key");
                    symbolSet.add(symbol);
                    if (in.minute()) continue;
                    if (row.getFieldRepetitionCount(1) == 0)
                        throw new IOException("Expected a date or timestamp, found null");
                    var day = stamp == null ? LocalDate.ofEpochDay(row.getInteger(1, 0))
                            : ParquetJson.instant(row.getLong(1, 0), stamp.getUnit()).atZone(zone).toLocalDate();
                    counts.merge(day.toString(), 1L, Long::sum);
                }
            }
        }
        return new Coverage(symbolSet.size(), symbolSet.contains(""), counts);
    }
}
