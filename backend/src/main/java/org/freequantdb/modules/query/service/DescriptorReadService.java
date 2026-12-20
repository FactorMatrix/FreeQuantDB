package org.freequantdb.modules.query.service;

import org.freequantdb.modules.storage.repository.InventoryQueryStorage;
import org.freequantdb.infrastructure.parquet.ArrowFieldLabels;
import org.freequantdb.infrastructure.parquet.ParquetAccess;
import org.freequantdb.infrastructure.parquet.ParquetJson;

import org.apache.arrow.vector.types.pojo.Field;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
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
import java.util.concurrent.TimeUnit;

/** Read independently defined public schemas without relying on a built-in market contract. */
@Service
public class DescriptorReadService {
    private final InventoryQueryStorage inventory;

    public DescriptorReadService(InventoryQueryStorage inventory) {
        this.inventory = inventory;
    }

    record Descriptor(List<String> fields, String instrument, String time) {}
    record Evidence(String root, String file, String identity, Long size, Long modified, String sha256, boolean changed) {}
    record Package(Evidence evidence, Set<LocalDate> days) {}
    record Query(Descriptor descriptor, List<Package> packages, Set<String> instruments, List<String> selected,
                 String start, String end, int limit, long offset) {}
    record Instruments(Descriptor descriptor, Evidence evidence, List<String> known) {}
    record Schemas(Descriptor descriptor, String root, List<String> files) {}

    record VerifiedFile(String path, long size, long modified, Set<String> days) {}
    record ArrowPlan(Descriptor descriptor, List<VerifiedFile> files, List<String> fields,
                     Set<String> instruments, String start, String end) {}

    /** Consume the range planner's exact day-to-hash choices. Never glob the visible data directory. */
    @SuppressWarnings("unchecked")
    Map<String,Object> sdk(Path root, Path database, Map<String,Object> index, Map<String,Object> selected,
                           Map<String,Object> plan, Map<String,Object> args, boolean records) throws IOException {
        var descriptor = WorkbenchQueries.descriptor(index);
        var days = new LinkedHashMap<String,Set<String>>();
        var owners = (Map<String,String>)plan.get("source_hashes");
        var gaps = new TreeSet<>((java.util.Collection<String>)plan.get("unavailable_days"));
        for (String day : (java.util.Collection<String>)plan.get("data_days")) {
            String hash = owners.get(day);
            if (hash == null) {
                if (!Boolean.TRUE.equals(args.get("partial"))) throw new IOException("No verified package for " + day);
                gaps.add(day);
            } else days.computeIfAbsent(hash, key -> new TreeSet<>()).add(day);
        }
        var active = inventory.activeEvidence(database, (String)index.get("dataset"), (String)index.get("frequency"));
        var fields = (List<String>)selected.get("fields");
        var symbols = Set.copyOf((List<String>)selected.get("instruments"));
        String start = (String)args.get("startTime"), end = (String)args.get("endTime");
        var files = new ArrayList<VerifiedFile>();
        var packages = new ArrayList<Package>();
        var types = new LinkedHashMap<String,String>();
        for (var entry : days.entrySet()) {
            var file = active.get(entry.getKey());
            if (file == null) throw new IOException("Package changed during query planning");
            var evidence = new Evidence(root.toString(),file.path(),entry.getKey(),file.size(),file.modified(),null,false);
            // Removing a staging hard link changes ctime. Repeat verification once on
            // that transition, without relaxing the snapshot checks or selecting a new hash.
            Path immutable;
            for (int attempt = 0; ; attempt++) {
                try (var snapshot = Snapshot.open(descriptor,evidence)) {
                    immutable = snapshot.path;
                    if ((start != null || end != null) && !ParquetJson.timestamp(snapshot.schema.getType(descriptor.time())))
                        throw new IllegalArgumentException("Time filters require a timestamp column");
                    if (records) {
                        for (String name : fields) types.put(name, snapshot.schema.getType(name).toString());
                    }
                } catch (ChangedSnapshot changed) {
                    if (attempt == 0) continue;
                    throw changed;
                }
                break;
            }
            if (records) {
                packages.add(new Package(evidence,entry.getValue().stream().map(LocalDate::parse)
                        .collect(java.util.stream.Collectors.toSet())));
            } else {
                files.add(new VerifiedFile(immutable.toString(),file.size(),file.modified(),entry.getValue()));
            }
        }
        if (records) {
            var query = new Query(descriptor,packages,symbols,fields,start,end,((Number)args.get("limit")).intValue(),0);
            var result = read(query,true);
            return Map.of("projection", fields, "dtypes", types, "total_rows",result.get("total_rows"),
                    "records",result.get("records"));
        }
        return Map.of("catalog_read",new ArrowPlan(descriptor,files,fields,symbols,start,end),
                "metadata", Map.of("unavailable_days", gaps));
    }

    Map<String, Object> schema(Schemas request) throws IOException {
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
                        && ParquetAccess.timeKey(physical.getType(descriptor.time()), arrow.get(descriptor.time()))) {
                    var fields = arrow.isEmpty()
                            ? new org.apache.parquet.arrow.schema.SchemaConverter(true).fromParquet(physical).getArrowSchema().getFields()
                            : List.copyOf(arrow.values());
                    var types = new LinkedHashMap<String,String>();
                    var result = new LinkedHashMap<String,Object>();
                    for (var field : fields) {
                        types.put(field.getName(),ArrowFieldLabels.label(field));
                        if (field.getName().equals(descriptor.time()) && field.getType() instanceof org.apache.arrow.vector.types.pojo.ArrowType.Timestamp stamp)
                            result.put("timezone",stamp.getTimezone());
                    }
                    result.put("fields",types);
                    return result;
                }
            } catch (IOException | RuntimeException ignored) {
                // A stale package should not hide an available schema from a different package.
            }
        }
        return Map.of();
    }

    Map<String, Object> instruments(Instruments request) throws IOException {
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
        return Map.of("symbols", symbols, "projection", List.of(instrument));
    }

    Map<String, Object> page(Query in) throws IOException {
        return read(in, false);
    }

    private Map<String,Object> read(Query in, boolean countAll) throws IOException {
        var rows = new ArrayList<Map<String, Object>>();
        long total = 0;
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
                            total++;
                            if (rows.size() == in.limit()) {
                                if (countAll) continue;
                                return Map.of("records", rows, "hasMore", true);
                            }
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
        if (countAll) return Map.of("records", rows, "total_rows",total);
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

    private static final class ChangedSnapshot extends IOException {
        ChangedSnapshot(String name) { super("Local package changed while reading: " + name); }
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
                    if (!digest(path).equals(evidence.sha256()))
                        throw new IOException("Local package SHA-256 differs from its descriptor: " + evidence.file());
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

        private static String digest(Path path) throws IOException {
            MessageDigest digest;
            try { digest = MessageDigest.getInstance("SHA-256"); }
            catch (NoSuchAlgorithmException error) { throw new IllegalStateException(error); }
            byte[] data = new byte[1024 * 1024];
            try (InputStream stream = Files.newInputStream(path)) {
                for (int n; (n = stream.read(data)) != -1;) digest.update(data, 0, n);
            }
            return HexFormat.of().formatHex(digest.digest());
        }

        @Override public void close() throws IOException {
            try (reader) {
                if (!before.equals(ParquetAccess.Stamp.read(path)))
                    throw new ChangedSnapshot(name);
            }
        }
    }
}
