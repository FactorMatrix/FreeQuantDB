package org.freequantdb.core.query;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.freequantdb.core.jobs.AsyncOperations;
import org.freequantdb.core.management.ManagementDomain;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** Read independently defined public schemas without relying on a built-in market contract. */
@Service
public class DescriptorReadService implements ManagementDomain {
    private final ObjectMapper mapper;
    private final AsyncOperations jobs;
    private final ExecutorService readers = Executors.newFixedThreadPool(2);

    public DescriptorReadService(ObjectMapper mapper, AsyncOperations jobs) {
        this.mapper = mapper;
        this.jobs = jobs;
    }

    @Override
    public Set<String> operations() { return Set.of("descriptor.parquet_page", "descriptor.parquet_instruments", "descriptor.parquet_schema"); }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        return jobs.submit(readers, () -> {
            try {
                return switch (operation) {
                    case "descriptor.parquet_page" -> page(mapper.convertValue(args, Query.class));
                    case "descriptor.parquet_instruments" -> instruments(mapper.convertValue(args, Instruments.class));
                    default -> schema(mapper.convertValue(args, Schemas.class));
                };
            } catch (IOException error) {
                throw new UncheckedIOException(error.getMessage(), error);
            }
        });
    }

    @PreDestroy void close() { readers.shutdownNow(); }

    record Descriptor(List<String> fields, String instrument, String time) {}
    record Evidence(String root, String file, String identity, Long size, Long modified, String sha256, boolean changed) {}
    record Package(Evidence evidence, Set<LocalDate> days) {}
    record Query(Descriptor descriptor, List<Package> packages, Set<String> instruments, List<String> selected,
                 String start, String end, int limit, long offset) {}
    record Instruments(Descriptor descriptor, Evidence evidence, List<String> known) {}
    record Schemas(Descriptor descriptor, String root, List<String> files) {}

    private Map<String, Object> schema(Schemas request) throws IOException {
        var root = Path.of(request.root()).toRealPath();
        var descriptor = request.descriptor();
        for (String file : request.files()) {
            try {
                var path = root.resolve(file).normalize().toRealPath();
                if (!path.startsWith(root)) continue;
                var header = ParquetAccess.footer(path).getFileMetaData();
                var physical = header.getSchema();
                if (!physical.getFields().stream().map(Type::getName).toList().equals(descriptor.fields())) continue;
                var arrow = ParquetAccess.arrowFields(header);
                if (ParquetAccess.stringKey(physical.getType(descriptor.instrument()), arrow.get(descriptor.instrument()))
                        && ParquetAccess.timeKey(physical.getType(descriptor.time()), arrow.get(descriptor.time())))
                    return Map.of("schema", ParquetAccess.serializedSchema(header));
            } catch (IOException | RuntimeException ignored) {
                // A stale package should not hide an available schema from a different package.
            }
        }
        return Map.of();
    }

    private Map<String, Object> instruments(Instruments request) throws IOException {
        var symbols = new TreeSet<String>();
        String instrument = request.descriptor().instrument();
        try (var source = Snapshot.open(request.descriptor(), request.evidence())) {
            if (!request.known().isEmpty()) return Map.of("symbols", request.known());
            var projection = new MessageType(source.schema.getName(), source.schema.getType(instrument));
            var reader = source.reader;
            reader.setRequestedSchema(projection);
            var columns = new ColumnIOFactory().getColumnIO(projection, source.schema, true);
            for (int group = 0; group < reader.getRowGroups().size(); group++) {
                if (reader.getRowGroups().get(group).getRowCount() == 0) continue;
                try (var pages = reader.readRowGroup(group)) {
                    var records = columns.getRecordReader(pages, new GroupRecordConverter(projection));
                    for (long i = 0; i < pages.getRowCount(); i++) {
                        var row = records.read();
                        String symbol = row.getFieldRepetitionCount(0) == 0 ? "" : row.getString(0, 0);
                        if (symbol.isEmpty()) throw new IOException("Parquet contains missing instrument keys");
                        symbols.add(symbol);
                    }
                }
            }
        }
        return Map.of("symbols", symbols);
    }

    private Map<String, Object> page(Query in) throws IOException {
        var rows = new ArrayList<Map<String, Object>>();
        long skips = in.offset();
        String instrumentName = in.descriptor().instrument(), timeName = in.descriptor().time();
        var wanted = new LinkedHashSet<>(List.of(instrumentName, timeName));
        wanted.addAll(in.selected());
        for (var candidate : in.packages()) {
            try (var source = Snapshot.open(in.descriptor(), candidate.evidence())) {
                var projection = new MessageType(source.schema.getName(), wanted.stream().map(source.schema::getType).toList());
                var time = projection.getType(timeName);
                var timeType = time.getLogicalTypeAnnotation();
                var timeArrow = source.arrow.get(timeName);
                boolean timestamps = ParquetJson.timestamp(time);
                if (!timestamps && (in.start() != null || in.end() != null))
                    throw new IllegalArgumentException("Time filters require a timestamp column");
                var stamp = timestamps ? (LogicalTypeAnnotation.TimestampLogicalTypeAnnotation) timeType : null;
                var zone = stamp == null ? null : ParquetJson.zone(timeArrow, stamp);
                Instant first = bound(in.start(), stamp), last = bound(in.end(), stamp);
                var reader = source.reader;
                reader.setRequestedSchema(projection);
                var columns = new ColumnIOFactory().getColumnIO(projection, source.schema, true);
                int instrument = projection.getFieldIndex(instrumentName), timeColumn = projection.getFieldIndex(timeName);
                int[] fields = in.selected().stream().mapToInt(projection::getFieldIndex).toArray();
                for (int group = 0; group < reader.getRowGroups().size(); group++) {
                    if (reader.getRowGroups().get(group).getRowCount() == 0) continue;
                    try (var pages = reader.readRowGroup(group)) {
                        var records = columns.getRecordReader(pages, new GroupRecordConverter(projection));
                        for (long i = 0; i < pages.getRowCount(); i++) {
                            var row = records.read();
                            if (row.getFieldRepetitionCount(instrument) == 0 || row.getFieldRepetitionCount(timeColumn) == 0)
                                throw new IOException("Parquet contains missing time or instrument keys");
                            String symbol = row.getString(instrument, 0);
                            if (symbol.isEmpty()) throw new IOException("Parquet contains missing time or instrument keys");
                            if (!in.instruments().isEmpty() && !in.instruments().contains(symbol)) continue;
                            LocalDate day;
                            if (timestamps) {
                                Instant moment = ParquetJson.instant(row.getLong(timeColumn, 0), stamp.getUnit());
                                if ((first != null && moment.isBefore(first)) || (last != null && moment.isAfter(last)))
                                    continue;
                                day = moment.atZone(zone).toLocalDate();
                            } else {
                                day = LocalDate.ofEpochDay(row.getInteger(timeColumn, 0));
                            }
                            if (!candidate.days().contains(day)) continue;
                            if (skips > 0) {
                                skips--;
                                continue;
                            }
                            if (rows.size() == in.limit()) return Map.of("records", rows, "hasMore", true);
                            var content = new LinkedHashMap<String, Object>();
                            for (int j = 0; j < fields.length; j++) {
                                String name = in.selected().get(j);
                                content.put(name, ParquetJson.get(row, fields[j], projection.getType(fields[j]), source.arrow.get(name)));
                            }
                            rows.add(content);
                        }
                    }
                }
            }
        }
        return Map.of("records", rows, "hasMore", false);
    }

    private static Instant bound(String value, LogicalTypeAnnotation.TimestampLogicalTypeAnnotation timestamp) {
        if (value == null) return null;
        var precision = switch (timestamp.getUnit()) {
            case MILLIS -> ChronoUnit.MILLIS;
            case MICROS -> ChronoUnit.MICROS;
            case NANOS -> ChronoUnit.NANOS;
        };
        return OffsetDateTime.parse(value).toInstant().truncatedTo(precision);
    }

    private static boolean verified(ParquetAccess.Stamp stamp, Evidence evidence) {
        return stamp.size() == evidence.size() && stamp.modified().to(TimeUnit.NANOSECONDS) == evidence.modified();
    }

    private static final class Snapshot implements AutoCloseable {
        final ParquetFileReader reader;
        final MessageType schema;
        final Map<String, Field> arrow;
        final Path path;
        final String name;
        final ParquetAccess.Stamp before;

        private Snapshot(ParquetFileReader reader, Descriptor descriptor, Path path, ParquetAccess.Stamp before, String name)
                throws IOException {
            this.reader = reader;
            this.path = path;
            this.before = before;
            this.name = name;
            schema = reader.getFileMetaData().getSchema();
            if (!schema.getFields().stream().map(Type::getName).toList().equals(descriptor.fields()))
                throw new IOException("Physical Parquet column order differs from descriptor: " + name);
            arrow = ParquetAccess.arrowFields(reader.getFileMetaData());
            if (!ParquetAccess.stringKey(schema.getType(descriptor.instrument()), arrow.get(descriptor.instrument())))
                throw new IOException("Parquet instrument key must be a string");
            if (!ParquetAccess.timeKey(schema.getType(descriptor.time()), arrow.get(descriptor.time())))
                throw new IOException("Parquet time key must be a date or a zoned timestamp");
        }

        static Snapshot open(Descriptor descriptor, Evidence evidence) throws IOException {
            if (evidence.changed()) throw new IOException("Local package revision changed: " + evidence.file());
            Path root = Path.of(evidence.root()).toRealPath();
            var visible = root.resolve(evidence.file()).normalize();
            if (!visible.startsWith(root) || !visible.equals(visible.toRealPath()))
                throw new IOException("Catalog Parquet paths must be canonical: " + evidence.file());
            Path path = visible;
            if (evidence.identity() != null) {
                if (!evidence.identity().matches("[0-9a-f]{40}")) throw new IOException("Invalid local package identity");
                path = root.resolve(".state").resolve("history").resolve(evidence.identity()).resolve(visible.getFileName())
                        .toRealPath();
                if (!path.startsWith(root)) throw new IOException("Parquet history path escapes the data root");
            }
            var input = new LocalInputFile(path);
            var before = ParquetAccess.Stamp.read(path);
            var stream = input.newStream();
            ParquetFileReader reader = null;
            try {
                if (evidence.size() != null) {
                    if (!verified(before, evidence) || !verified(ParquetAccess.Stamp.read(visible), evidence))
                        throw new IOException("Verified package bytes changed: " + evidence.file());
                } else {
                    if (!digest(stream).equals(evidence.sha256()))
                        throw new IOException("Local package SHA-256 differs from its descriptor: " + evidence.file());
                    stream.seek(0);
                }
                reader = ParquetAccess.open(input, before, stream);
                return new Snapshot(reader, descriptor, path, before, evidence.file());
            } catch (IOException | RuntimeException error) {
                try {
                    if (reader == null) stream.close();
                    else reader.close();
                } catch (IOException cleanup) { error.addSuppressed(cleanup); }
                throw error;
            }
        }

        private static String digest(SeekableInputStream stream) throws IOException {
            MessageDigest digest;
            try { digest = MessageDigest.getInstance("SHA-256"); }
            catch (NoSuchAlgorithmException error) { throw new IllegalStateException(error); }
            byte[] data = new byte[1024 * 1024];
            for (int n; (n = stream.read(data)) != -1;) digest.update(data, 0, n);
            return HexFormat.of().formatHex(digest.digest());
        }

        @Override public void close() throws IOException {
            try (reader) {
                if (!before.equals(ParquetAccess.Stamp.read(path)))
                    throw new IOException("Local package changed while reading: " + name);
            }
        }
    }
}
