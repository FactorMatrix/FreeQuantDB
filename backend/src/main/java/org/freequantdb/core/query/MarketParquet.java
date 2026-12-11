package org.freequantdb.core.query;

import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.RecordReader;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** An open immutable market package with projected row group scans. */
final class MarketParquet implements AutoCloseable {
    private static final long FOOTER_AGE_NANOS = java.time.Duration.ofSeconds(20).toNanos();
    private static final LinkedHashMap<Path, Footer> FOOTERS = new LinkedHashMap<>(16, .75f, true);
    private final ParquetFileReader reader;
    private final MessageType schema;
    private List<String> projected;
    private MessageType projection;

    private MarketParquet(ParquetFileReader reader, Map<String, String> fields, String timezone)
            throws IOException {
        this.reader = reader;
        schema = reader.getFileMetaData().getSchema();
        if (!schema.getFields().stream().map(Type::getName).toList().equals(new ArrayList<>(fields.keySet())))
            throw incompatible();
        for (var field : schema.getFields()) {
            if (!field.isPrimitive() || !field.isRepetition(Type.Repetition.OPTIONAL))
                throw incompatible();
            var primitive = field.asPrimitiveType();
            var logical = field.getLogicalTypeAnnotation();
            var physical = primitive.getPrimitiveTypeName();
            boolean valid = switch (fields.get(field.getName())) {
                case "string" -> physical == PrimitiveTypeName.BINARY
                        && logical instanceof LogicalTypeAnnotation.StringLogicalTypeAnnotation;
                case "date" -> physical == PrimitiveTypeName.INT32
                        && logical instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation;
                case "timestamp" -> physical == PrimitiveTypeName.INT64
                        && logical instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation stamp
                        && stamp.getUnit() == LogicalTypeAnnotation.TimeUnit.MICROS
                        && stamp.isAdjustedToUTC();
                case "float64" -> physical == PrimitiveTypeName.DOUBLE && logical == null;
                default -> false;
            };
            if (!valid) throw incompatible();
        }
        var metadata = reader.getFileMetaData().getKeyValueMetaData();
        String arrow = metadata.get("ARROW:schema");
        if (arrow != null) {
            try (var source = new ReadChannel(Channels.newChannel(
                    new ByteArrayInputStream(Base64.getDecoder().decode(arrow))))) {
                var actual = MessageSerializer.deserializeSchema(source).getFields();
                var expected = ArrowMarketOutput.fields(fields, timezone);
                if (actual.size() != expected.size()) throw incompatible();
                for (int i = 0; i < actual.size(); i++) {
                    var a = actual.get(i);
                    var b = expected.get(i);
                    if (!a.getName().equals(b.getName()) || !a.getType().equals(b.getType())
                            || a.isNullable() != b.isNullable() || a.getDictionary() != null)
                        throw incompatible();
                }
            }
        } else if (fields.containsValue("timestamp") && !"UTC".equals(timezone)) {
            throw incompatible();
        }
    }

    static MarketParquet open(Path path, Map<String, String> fields, String timezone) throws IOException {
        var attributes = Files.readAttributes(path, BasicFileAttributes.class);
        var stamp = new Stamp(attributes.size(), attributes.lastModifiedTime(), attributes.fileKey());
        var input = new LocalInputFile(path);
        var options = ParquetReadOptions.builder(new PlainParquetConfiguration())
                .withCodecFactory(new ParquetCompression()).build();
        Footer cached;
        synchronized (FOOTERS) {
            cached = FOOTERS.get(path);
            if (cached != null && (!cached.stamp().equals(stamp)
                    || System.nanoTime() - cached.addedAt() > FOOTER_AGE_NANOS)) {
                FOOTERS.remove(path);
                cached = null;
            }
        }
        final ParquetFileReader source;
        if (cached == null) {
            source = ParquetFileReader.open(input, options);
        } else {
            var stream = input.newStream();
            try { source = ParquetFileReader.open(input, cached.metadata(), options, stream); }
            catch (IOException | RuntimeException error) {
                try { stream.close(); }
                catch (IOException cleanup) { error.addSuppressed(cleanup); }
                throw error;
            }
        }
        try {
            var result = new MarketParquet(source, fields, timezone);
            if (cached == null && stamp.key() != null && result.groups() < 2048) {
                synchronized (FOOTERS) {
                    FOOTERS.put(path, new Footer(stamp, source.getFooter(), System.nanoTime()));
                    if (FOOTERS.size() > 24) FOOTERS.remove(FOOTERS.keySet().iterator().next());
                }
            }
            return result;
        } catch (IOException | RuntimeException error) {
            try { source.close(); }
            catch (IOException cleanup) { error.addSuppressed(cleanup); }
            throw error;
        }
    }

    private record Stamp(long size, FileTime modified, Object key) {}
    private record Footer(Stamp stamp, ParquetMetadata metadata, long addedAt) {}

    private static IOException incompatible() {
        return new IOException("Physical column order/types differ from market contract");
    }

    String minuteDays() {
        return reader.getFileMetaData().getKeyValueMetaData().get("fqdb.trading_day_row_groups.v1");
    }

    int groups() { return reader.getRowGroups().size(); }
    long rows(int group) { return reader.getRowGroups().get(group).getRowCount(); }

    boolean oneDay(int group, long day) {
        var stats = statistics(group, "trading_date");
        return stats != null && stats.hasNonNullValue() && stats.isNumNullsSet() && stats.getNumNulls() == 0
                && ((Integer) stats.genericGetMin()) == day && ((Integer) stats.genericGetMax()) == day;
    }

    boolean matchInstrument(int group, java.util.NavigableSet<String> symbols) {
        if (symbols.isEmpty()) return true;
        var stats = statistics(group, "instrument");
        if (stats == null || !stats.hasNonNullValue()) return true;
        String candidate = symbols.ceiling(((Binary) stats.genericGetMin()).toStringUsingUTF8());
        return candidate != null && candidate.compareTo(((Binary) stats.genericGetMax()).toStringUsingUTF8()) <= 0;
    }

    private org.apache.parquet.column.statistics.Statistics<?> statistics(int group, String name) {
        return reader.getRowGroups().get(group).getColumns().get(schema.getFieldIndex(name)).getStatistics();
    }

    Map<String, List<Integer>> dailyGroups(String first, String last) throws IOException {
        long low = LocalDate.parse(first).toEpochDay(), high = LocalDate.parse(last).toEpochDay();
        var byDay = new TreeMap<String, List<Integer>>();
        for (int group = 0; group < groups(); group++) {
            if (rows(group) == 0) continue;
            var stats = statistics(group, "trading_date");
            if (stats != null && stats.hasNonNullValue()) {
                int min = (Integer) stats.genericGetMin(), max = (Integer) stats.genericGetMax();
                if (max < low || min > high) continue;
                if (min == max && stats.isNumNullsSet() && stats.getNumNulls() == 0) {
                    byDay.computeIfAbsent(LocalDate.ofEpochDay(min).toString(), d -> new ArrayList<>()).add(group);
                    continue;
                }
            }
            var days = new java.util.HashSet<Integer>();
            try (var scan = scan(group, List.of("trading_date"))) {
                for (long i = 0; i < scan.size(); i++) {
                    Group row = scan.next();
                    if (row.getFieldRepetitionCount(0) == 0) throw new IOException("Missing trading_date in physical Parquet rows");
                    int day = row.getInteger(0, 0);
                    if (day >= low && day <= high) days.add(day);
                }
            }
            for (int day : days)
                byDay.computeIfAbsent(LocalDate.ofEpochDay(day).toString(), d -> new ArrayList<>()).add(group);
        }
        return byDay;
    }

    Scan scan(int group, List<String> columns) throws IOException {
        if (!columns.equals(projected)) {
            projection = new MessageType(schema.getName(), columns.stream().map(schema::getType).toList());
            reader.setRequestedSchema(projection);
            projected = columns;
        }
        var pages = reader.readRowGroup(group);
        if (pages == null) throw new IOException("Missing or invalid trading-day row-group index");
        try {
            var records = new ColumnIOFactory().getColumnIO(projection, schema, true)
                    .getRecordReader(pages, new GroupRecordConverter(projection));
            return new Scan(pages, records);
        } catch (RuntimeException error) {
            pages.close();
            throw error;
        }
    }

    record Scan(PageReadStore pages, RecordReader<Group> records) implements AutoCloseable {
        long size() { return pages.getRowCount(); }
        Group next() { return records.read(); }
        @Override public void close() { pages.close(); }
    }

    @Override public void close() throws IOException { reader.close(); }
}
