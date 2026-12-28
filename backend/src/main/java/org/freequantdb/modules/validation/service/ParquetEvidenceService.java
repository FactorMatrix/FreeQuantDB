package org.freequantdb.modules.validation.service;

import org.freequantdb.modules.market.service.MinuteDayIndex;

import org.freequantdb.infrastructure.parquet.ParquetAccess;
import org.freequantdb.infrastructure.parquet.ParquetJson;
import org.freequantdb.modules.catalog.model.ArchiveRowIndex;
import org.freequantdb.modules.catalog.service.PublicationInputs;

import org.apache.arrow.vector.types.pojo.Field;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Read local package evidence once, projecting only the two keys for a deep inspection. */
@Service
public class ParquetEvidenceService {
    private final MinuteDayIndex minuteIndex;
    private final PublicationInputs publication;

    public ParquetEvidenceService(MinuteDayIndex minuteIndex, PublicationInputs publication) {
        this.minuteIndex = minuteIndex;
        this.publication = publication;
    }

    record Request(String path, List<String> fields, String instrument, String time, boolean deep, boolean minute,
                   String first, String last, Map<String, Object> descriptor) {
        Request(String path, List<String> fields, String instrument, String time, boolean deep, boolean minute,
                String first, String last) {
            this(path, fields, instrument, time, deep, minute, first, last, null);
        }
    }

    public Map<String, Object> inspectLight(Path path, List<String> fields, String instrument, String time)
            throws IOException {
        return inspect(new Request(path.toString(), fields, instrument, time, false, false, null, null));
    }

    public Map<String, Object> inspect(Path path, List<String> fields, String instrument, String time,
                                       boolean deep, boolean minute, String first, String last) throws IOException {
        return inspect(new Request(path.toString(), fields, instrument, time, deep, minute, first, last));
    }

    public Map<String, Object> inspect(Path path, List<String> fields, String instrument, String time,
                                       boolean deep, boolean minute, String first, String last,
                                       Map<String, Object> descriptor) throws IOException {
        return inspect(new Request(path.toString(), fields, instrument, time, deep, minute, first, last, descriptor));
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
        publication.publicationSchema(Map.of("expected", in.fields(), "actual", names,
                "strings", physical.containsField(in.instrument())
                        && ParquetAccess.stringKey(physical.getType(in.instrument()), arrow.get(in.instrument())),
                "dates", physical.containsField(in.time()) && ParquetAccess.timeKey(physical.getType(in.time()), arrow.get(in.time()))));
    }

    public Map<String,Object> statistics(Path path, List<String> fields, String instrument, String time, boolean minute)
            throws IOException {
        return statistics(new Request(path.toString(), fields, instrument, time, true, minute, "0001-01-01", "9999-12-31"));
    }

    public Map<String,Object> statistics(Path path, List<String> fields, String instrument, String time,
                                         boolean minute, Map<String, Object> descriptor) throws IOException {
        return statistics(new Request(path.toString(), fields, instrument, time, true, minute,
                "0001-01-01", "9999-12-31", descriptor));
    }

    private Map<String, Object> statistics(Request in) throws IOException {
        try (var reader = ParquetAccess.open(Path.of(in.path()))) {
            var physical = reader.getFileMetaData().getSchema();
            var names = physical.getFields().stream().map(Type::getName).toList();
            var arrow = ParquetAccess.arrowFields(reader.getFileMetaData());
            validate(in, physical, names, arrow);
            var scan = coverage(reader, physical, arrow, in, true);
            var stats = publication.publicationStatistics(Map.of(
                    "counts", scan.counts(), "empty_instrument", scan.emptyKey(), "instruments", scan.instruments(),
                    "rows", reader.getRecordCount()));
            return Map.of("statistics", stats, "counts", scan.counts());
        }
    }

    private record Coverage(int instruments, boolean emptyKey, TreeMap<String, Long> counts) {
        Map<String, Object> evidence() {
            if (instruments == 0) throw new IllegalArgumentException("Parquet contains no usable instrument keys");
            if (counts.isEmpty()) return Map.of("instruments", instruments);
            return Map.of("instruments", instruments, "data_days", counts.size(),
                    "start_date", counts.firstKey(), "end_date", counts.lastKey());
        }
    }

    private Coverage coverage(ParquetFileReader reader, MessageType physical, Map<String, Field> arrow,
                              Request in, boolean publishing) throws IOException {
        var counts = new TreeMap<String, Long>();
        boolean explicitOrder = false;
        if (ArchiveRowIndex.hasExplicitRowOrder(in.descriptor())) {
            try {
                var resolved = ArchiveRowIndex.rowCounts(in.descriptor(), reader.getRecordCount());
                if (resolved != null) {
                    counts.putAll(resolved);
                    explicitOrder = true;
                }
            } catch (IllegalArgumentException malformed) {
                throw new IOException(malformed.getMessage(), malformed);
            }
        }
        if (!explicitOrder && in.minute()) {
            String raw = reader.getFileMetaData().getKeyValueMetaData().get("fqdb.trading_day_row_groups.v1");
            if (raw == null && publishing) throw new IOException("Minute Parquet requires a trading-day row-group index");
            if (raw != null) {
                var decoded = (Map<?, ?>) minuteIndex.decode(Map.of(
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
                (in.minute() || explicitOrder) && !publishing ? List.of(instrument) : List.of(instrument, time));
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
                    if (in.minute() || explicitOrder) continue;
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
