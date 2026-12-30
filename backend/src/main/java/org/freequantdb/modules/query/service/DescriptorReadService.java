package org.freequantdb.modules.query.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Dictionary;
import org.apache.parquet.column.EncodingStats;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.DictionaryPageReadStore;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.catalog.model.ArchiveRowIndex;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.storage.api.InventoryReadApi;
import org.freequantdb.modules.validation.service.FileIntegrityValidator;
import org.freequantdb.infrastructure.parquet.ArrowFieldLabels;
import org.freequantdb.infrastructure.parquet.ParquetAccess;
import org.freequantdb.infrastructure.parquet.ParquetJson;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/** Read independently defined public schemas without relying on a built-in market contract. */
@Service
public class DescriptorReadService {
    public static final String INSTRUMENTS_CACHE = ".state/catalog/instruments";
    private static final int MAX_INSTRUMENT_CACHE_BYTES = 4 * 1024 * 1024;
    private static final ObjectMapper CACHE_JSON = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};

    private final InventoryReadApi inventory;
    private final LocalCatalogFiles catalog;

    public DescriptorReadService(InventoryReadApi inventory, LocalCatalogFiles catalog) {
        this.inventory = inventory;
        this.catalog = catalog;
    }

    record Descriptor(List<String> fields, String instrument, String time) {}
    record Evidence(String root, String file, String identity, Long size, Long modified, String sha256, boolean changed) {}
    record Package(Evidence evidence, Set<LocalDate> days, Map<String, Object> rowDescriptor) {
        Package(Evidence evidence, Set<LocalDate> days) {
            this(evidence, days, null);
        }
    }
    record Query(Descriptor descriptor, List<Package> packages, Set<String> instruments, List<String> selected,
                 String start, String end, int limit, long offset) {}
    record Instruments(Descriptor descriptor, Evidence evidence, List<String> known) {}
    record Schemas(Descriptor descriptor, String root, List<String> files) {}

    record VerifiedFile(String path, long size, long modified, Set<String> days,
                        List<List<Object>> rowDateRuns, String rowDateOrder, Map<String, Long> dailyRows) {
        VerifiedFile(String path, long size, long modified, Set<String> days) {
            this(path, size, modified, days, null, null, null);
        }
    }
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
        String activeScope = org.freequantdb.modules.catalog.model.CatalogManifest.requireScope(index);
        var active = inventory.activeEvidenceByScope(database, activeScope);
        var fields = (List<String>)selected.get("fields");
        var symbols = Set.copyOf((List<String>)selected.get("instruments"));
        String start = (String)args.get("startTime"), end = (String)args.get("endTime");
        var files = new ArrayList<VerifiedFile>();
        var packages = new ArrayList<Package>();
        for (var entry : days.entrySet()) {
            var file = active.get(entry.getKey());
            if (file == null) throw new IOException("Package changed during query planning");
            var evidence = new Evidence(root.toString(),file.path(),entry.getKey(),file.size(),file.modified(),null,false);
            var pkgDescriptor = lookupPackageDescriptor(root, file.path(), entry.getKey());
            if (records) {
                packages.add(new Package(evidence,entry.getValue().stream().map(LocalDate::parse)
                        .collect(java.util.stream.Collectors.toSet()), pkgDescriptor));
                continue;
            }
            // Removing a staging hard link changes ctime. Repeat verification once on
            // that transition, without relaxing the snapshot checks or selecting a new hash.
            Path immutable;
            for (int attempt = 0; ; attempt++) {
                try (var snapshot = Snapshot.open(descriptor,evidence)) {
                    immutable = snapshot.path;
                    if ((start != null || end != null) && !ParquetJson.timestamp(snapshot.schema.getType(descriptor.time())))
                        throw new IllegalArgumentException("Time filters require a timestamp column");
                } catch (ChangedSnapshot changed) {
                    if (attempt == 0) continue;
                    throw changed;
                }
                break;
            }
            var runs = pkgDescriptor != null && pkgDescriptor.get("row_date_runs") instanceof List<?> list
                    ? (List<List<Object>>) list : null;
            var order = pkgDescriptor != null && pkgDescriptor.get("row_date_order") instanceof String s ? s : null;
            Map<String, Long> dailyRows = null;
            if (pkgDescriptor != null && pkgDescriptor.get("daily_rows") instanceof Map<?, ?> rawDaily) {
                dailyRows = new LinkedHashMap<>();
                for (var row : rawDaily.entrySet()) {
                    dailyRows.put(String.valueOf(row.getKey()), ((Number) row.getValue()).longValue());
                }
            }
            files.add(new VerifiedFile(immutable.toString(),file.size(),file.modified(),entry.getValue(),
                    runs, order, dailyRows));
        }
        if (records) {
            var query = new Query(descriptor,packages,symbols,fields,start,end,((Number)args.get("limit")).intValue(),0);
            // Collect types from the same verified reader as the rows, including empty selections.
            // A transient hard-link change discards the whole attempt. Never mix snapshots.
            try { return read(query, true); }
            catch (ChangedSnapshot changed) { return read(query, true); }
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
                boolean hasInst = descriptor.instrument() != null && !descriptor.instrument().isEmpty();
                boolean hasTime = descriptor.time() != null && !descriptor.time().isEmpty();
                boolean instOk = !hasInst || ParquetAccess.stringKey(physical.getType(descriptor.instrument()), arrow.get(descriptor.instrument()));
                boolean timeOk = !hasTime || ParquetAccess.timeKey(physical.getType(descriptor.time()), arrow.get(descriptor.time()));
                if (instOk && timeOk) {
                    var fields = arrow.isEmpty()
                            ? new org.apache.parquet.arrow.schema.SchemaConverter(true).fromParquet(physical).getArrowSchema().getFields()
                            : List.copyOf(arrow.values());
                    var types = new LinkedHashMap<String,String>();
                    var result = new LinkedHashMap<String,Object>();
                    for (var field : fields) {
                        types.put(field.getName(),ArrowFieldLabels.label(field));
                        if (hasTime && field.getName().equals(descriptor.time()) && field.getType() instanceof org.apache.arrow.vector.types.pojo.ArrowType.Timestamp stamp)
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
        String instrument = request.descriptor().instrument();
        if (instrument == null || instrument.isEmpty()) return Map.of("symbols", List.of());
        if (!request.known().isEmpty()) return Map.of("symbols", request.known());
        try (var source = Snapshot.open(request.descriptor(), request.evidence())) {
            var symbols = extractDistinctInstruments(source.reader, source.schema, instrument);
            return Map.of("symbols", symbols, "projection", List.of(instrument));
        }
    }

    /**
     * Unified data-side handler for {@code query.instruments_batch}, executed verbatim in local
     * mode and inside {@code DataLocalWorker} over SSH. Uses Parquet dictionary pages when safe,
     * caches per-package symbol sets under {@value #INSTRUMENTS_CACHE}, and never touches SQLite.
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> executeDataSideInstruments(
            Path root,
            Map<String, Object> payload,
            int ioConcurrency,
            Consumer<Map<String, Object>> onProgress) {
        String instrument = payload.get("instrument") instanceof String s ? s : "";
        List<Map<String, Object>> items = payload.get("items") instanceof List<?> raw
                ? (List<Map<String, Object>>) raw : List.of();
        if (instrument.isEmpty() || items.isEmpty()) {
            return Map.of("symbols", List.of(), "scanned_files", 0, "cache_hits", 0, "incomplete_files", 0);
        }
        Path realRoot;
        try {
            realRoot = root.toRealPath();
        } catch (IOException error) {
            throw new IllegalArgumentException("无法访问数据目录：" + error.getMessage(), error);
        }
        Path cacheDir;
        try {
            cacheDir = LocalFileEvidence.checked(realRoot, INSTRUMENTS_CACHE);
        } catch (IOException | IllegalArgumentException ignored) {
            cacheDir = null;
        }
        Path finalCacheDir = cacheDir;
        var scannedFiles = new AtomicInteger();
        var cacheHits = new AtomicInteger();
        var incompleteFiles = new AtomicInteger();
        var done = new AtomicInteger();
        int total = items.size();

        List<List<String>> perFile = FileIntegrityValidator.runBounded(items, ioConcurrency, item -> {
            String relFile = item.get("file") instanceof String s ? s : "";
            String identity = item.get("identity") instanceof String s && !s.isBlank() ? s : null;
            Long expectedSize = item.get("size") instanceof Number n ? n.longValue() : null;
            Long expectedModified = item.get("modified") instanceof Number n ? n.longValue() : null;
            String expectedSha = item.get("sha256") instanceof String s && !s.isBlank() ? s : null;
            try {
                if (relFile.isEmpty()) {
                    incompleteFiles.incrementAndGet();
                    return List.<String>of();
                }
                var visible = realRoot.resolve(relFile).normalize();
                if (!visible.startsWith(realRoot) || !visible.equals(visible.toRealPath())) {
                    incompleteFiles.incrementAndGet();
                    return List.<String>of();
                }
                Path path = visible;
                if (identity != null) {
                    if (!identity.matches("[0-9a-f]{40}|sha256-[0-9a-f]{64}")) {
                        incompleteFiles.incrementAndGet();
                        return List.<String>of();
                    }
                    path = realRoot.resolve(".state").resolve("history").resolve(identity)
                            .resolve(visible.getFileName()).toRealPath();
                    if (!path.startsWith(realRoot)) {
                        incompleteFiles.incrementAndGet();
                        return List.<String>of();
                    }
                }
                var before = ParquetAccess.Stamp.read(path);
                long actualSize = before.size();
                long actualMtime = before.modified().to(TimeUnit.NANOSECONDS);
                if (expectedSize != null) {
                    if (expectedModified == null) {
                        incompleteFiles.incrementAndGet();
                        return List.<String>of();
                    }
                    var evidence = new Evidence(realRoot.toString(), relFile, identity,
                            expectedSize, expectedModified, expectedSha, false);
                    if (!verified(before, evidence) || !verified(ParquetAccess.Stamp.read(visible), evidence)) {
                        incompleteFiles.incrementAndGet();
                        return List.<String>of();
                    }
                }
                if (expectedSize == null && expectedSha == null) {
                    incompleteFiles.incrementAndGet();
                    return List.<String>of();
                }
                List<String> cached = finalCacheDir == null
                        ? null
                        : readInstrumentCache(
                                finalCacheDir, relFile, instrument, identity, actualSize, actualMtime, expectedSha);
                if (cached != null) {
                    cacheHits.incrementAndGet();
                    return cached;
                }
                if (expectedSize == null) {
                    if (!Snapshot.digest(path, before).equals(expectedSha)) {
                        incompleteFiles.incrementAndGet();
                        return List.<String>of();
                    }
                }
                var input = new LocalInputFile(path);
                var stream = input.newStream();
                ParquetFileReader reader = null;
                List<String> extracted;
                try {
                    reader = ParquetAccess.open(input, before, stream);
                    var schema = reader.getFileMetaData().getSchema();
                    var arrow = ParquetAccess.arrowFields(reader.getFileMetaData());
                    if (!schema.containsField(instrument)
                            || !ParquetAccess.stringKey(schema.getType(instrument), arrow.get(instrument))) {
                        incompleteFiles.incrementAndGet();
                        return List.<String>of();
                    }
                    extracted = List.copyOf(extractDistinctInstruments(reader, schema, instrument));
                } finally {
                    if (reader == null) stream.close();
                    else reader.close();
                }
                if (!before.equals(ParquetAccess.Stamp.read(path))) {
                    incompleteFiles.incrementAndGet();
                    return List.<String>of();
                }
                scannedFiles.incrementAndGet();
                if (finalCacheDir != null) {
                    writeInstrumentCache(
                            finalCacheDir, relFile, instrument, identity, actualSize, actualMtime, expectedSha, extracted);
                }
                return extracted;
            } catch (IOException | RuntimeException ignored) {
                incompleteFiles.incrementAndGet();
                return List.<String>of();
            } finally {
                if (onProgress != null) {
                    onProgress.accept(Map.of(
                            "operation", "query.instruments_batch",
                            "done", done.incrementAndGet(),
                            "total", total,
                            "detail", relFile));
                }
            }
        });
        var symbols = new TreeSet<String>();
        for (var list : perFile) symbols.addAll(list);
        return Map.of(
                "symbols", List.copyOf(symbols),
                "scanned_files", scannedFiles.get(),
                "cache_hits", cacheHits.get(),
                "incomplete_files", incompleteFiles.get());
    }

    static TreeSet<String> extractDistinctInstruments(
            ParquetFileReader reader, MessageType schema, String instrument) throws IOException {
        var projection = new MessageType(schema.getName(), schema.getType(instrument));
        reader.setRequestedSchema(projection);
        ColumnDescriptor columnDescriptor = projection.getColumnDescription(new String[]{instrument});
        var symbols = new TreeSet<String>();
        ColumnIOFactory ioFactory = null;
        var rowGroups = reader.getRowGroups();
        for (int group = 0; group < rowGroups.size(); group++) {
            BlockMetaData block = rowGroups.get(group);
            if (block.getRowCount() == 0) continue;
            ColumnChunkMetaData colMeta = findColumn(block, columnDescriptor.getPath());
            var stats = colMeta == null ? null : colMeta.getStatistics();
            if (stats != null && stats.isNumNullsSet() && stats.getNumNulls() > 0) {
                throw new IOException("Parquet contains missing instrument keys");
            }
            if (stats != null && stats.isNumNullsSet() && stats.getNumNulls() == 0 && stats.hasNonNullValue()
                    && stats.genericGetMin() instanceof Binary min && stats.genericGetMax() instanceof Binary max
                    && min.equals(max)) {
                String value = min.toStringUsingUTF8();
                if (value.isEmpty()) throw new IOException("Parquet contains missing instrument keys");
                symbols.add(value);
                continue;
            }
            if (colMeta != null && readFromDictionary(reader, group, colMeta, columnDescriptor, stats, symbols)) {
                continue;
            }
            if (ioFactory == null) ioFactory = new ColumnIOFactory();
            var columns = ioFactory.getColumnIO(projection, schema, true);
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
        return symbols;
    }

    private static ColumnChunkMetaData findColumn(BlockMetaData block, String[] path) {
        for (ColumnChunkMetaData col : block.getColumns()) {
            if (Arrays.equals(col.getPath().toArray(), path)) return col;
        }
        return null;
    }

    private static boolean readFromDictionary(
            ParquetFileReader reader,
            int group,
            ColumnChunkMetaData colMeta,
            ColumnDescriptor descriptor,
            org.apache.parquet.column.statistics.Statistics<?> stats,
            Set<String> symbols) throws IOException {
        if (stats == null || !stats.isNumNullsSet() || stats.getNumNulls() != 0) return false;
        EncodingStats encodings = colMeta.getEncodingStats();
        if (encodings == null || !encodings.hasDictionaryPages() || encodings.hasNonDictionaryEncodedPages()) {
            return false;
        }
        DictionaryPageReadStore dictStore = reader.getDictionaryReader(group);
        if (dictStore == null) return false;
        DictionaryPage page = dictStore.readDictionaryPage(descriptor);
        if (page == null) return false;
        Dictionary dictionary;
        try {
            dictionary = page.decode(descriptor);
        } catch (RuntimeException undecodable) {
            return false;
        }
        int maxId = dictionary.getMaxId();
        var batch = new ArrayList<String>(Math.max(1, maxId + 1));
        for (int id = 0; id <= maxId; id++) {
            Binary value = dictionary.decodeToBinary(id);
            String symbol = value == null ? "" : value.toStringUsingUTF8();
            if (symbol.isEmpty()) throw new IOException("Parquet contains missing instrument keys");
            batch.add(symbol);
        }
        symbols.addAll(batch);
        return true;
    }

    private static String instrumentCacheName(String relFile, String instrument) {
        try {
            MessageDigest sha = MessageDigest.getInstance("SHA-256");
            sha.update(relFile.getBytes(StandardCharsets.UTF_8));
            sha.update((byte) 0);
            sha.update(instrument.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(sha.digest()) + ".json";
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    @SuppressWarnings("unchecked")
    private static List<String> readInstrumentCache(
            Path cacheDir, String relFile, String instrument, String identity,
            long size, long mtimeNs, String expectedSha) {
        Path file = cacheDir.resolve(instrumentCacheName(relFile, instrument));
        try (var input = Files.newInputStream(file, LinkOption.NOFOLLOW_LINKS)) {
            byte[] bytes = input.readNBytes(MAX_INSTRUMENT_CACHE_BYTES + 1);
            if (bytes.length > MAX_INSTRUMENT_CACHE_BYTES) return null;
            Map<String, Object> saved = CACHE_JSON.readValue(bytes, MAP_TYPE);
            if (!Objects.equals(relFile, saved.get("file"))
                    || !Objects.equals(instrument, saved.get("instrument"))
                    || !Objects.equals(identity, saved.get("identity"))
                    || !Objects.equals(expectedSha, saved.get("sha256"))
                    || !(saved.get("size") instanceof Number s) || s.longValue() != size
                    || !LocalFileEvidence.sameMtimeValues(saved.get("mtime_ns"), mtimeNs)
                    || !(saved.get("symbols") instanceof List<?> raw)) {
                return null;
            }
            var out = new ArrayList<String>(raw.size());
            for (Object item : raw) {
                if (!(item instanceof String text) || text.isEmpty()) return null;
                out.add(text);
            }
            return out;
        } catch (IOException | RuntimeException ignored) {
            return null;
        }
    }

    private static void writeInstrumentCache(
            Path cacheDir, String relFile, String instrument, String identity,
            long size, long mtimeNs, String expectedSha, List<String> symbols) {
        var doc = new LinkedHashMap<String, Object>();
        doc.put("file", relFile);
        doc.put("instrument", instrument);
        doc.put("identity", identity);
        doc.put("sha256", expectedSha);
        doc.put("size", size);
        doc.put("mtime_ns", mtimeNs);
        doc.put("symbols", symbols);
        try {
            byte[] bytes = CACHE_JSON.writeValueAsBytes(doc);
            if (bytes.length <= MAX_INSTRUMENT_CACHE_BYTES) {
                FileOperations.writeAtomic(cacheDir.resolve(instrumentCacheName(relFile, instrument)), bytes, false);
            }
        } catch (IOException ignored) {
            // A read-only cache must never block reading instruments.
        }
    }

    Map<String, Object> page(Query in) throws IOException {
        return read(in, false);
    }

    private Map<String,Object> read(Query in, boolean countAll) throws IOException {
        var rows = new ArrayList<Map<String, Object>>();
        long total = 0;
        long skips = in.offset();
        String instrumentName = in.descriptor().instrument(), timeName = in.descriptor().time();
        boolean hasInstrument = instrumentName != null && !instrumentName.isEmpty();
        boolean hasTime = timeName != null && !timeName.isEmpty();
        if (!hasInstrument && !in.instruments().isEmpty())
            throw new IllegalArgumentException("Instrument filters require an instrument column");
        if (!hasTime && (in.start() != null || in.end() != null))
            throw new IllegalArgumentException("Time filters require a timestamp column");
        var wanted = new LinkedHashSet<String>();
        if (hasInstrument) wanted.add(instrumentName);
        if (hasTime) wanted.add(timeName);
        wanted.addAll(in.selected());
        var types = new LinkedHashMap<String,String>();
        var symbols = new TreeSet<Binary>(Binary::lexicographicCompare);
        for (var instrumentId : in.instruments()) symbols.add(Binary.fromString(instrumentId));
        for (var candidate : in.packages()) {
            try (var source = Snapshot.open(in.descriptor(), candidate.evidence())) {
                var projection = new MessageType(source.schema.getName(), wanted.stream().map(source.schema::getType).toList());
                boolean timestamps = false;
                LogicalTypeAnnotation.TimestampLogicalTypeAnnotation stamp = null;
                ZoneId zone = null;
                if (hasTime) {
                    var time = projection.getType(timeName);
                    var timeType = time.getLogicalTypeAnnotation();
                    var timeArrow = source.arrow.get(timeName);
                    timestamps = ParquetJson.timestamp(time);
                    if (!timestamps && (in.start() != null || in.end() != null))
                        throw new IllegalArgumentException("Time filters require a timestamp column");
                    stamp = timestamps ? (LogicalTypeAnnotation.TimestampLogicalTypeAnnotation) timeType : null;
                    zone = stamp == null ? null : ParquetJson.zone(timeArrow, stamp);
                }
                Instant first = bound(in.start(), stamp), last = bound(in.end(), stamp);
                var reader = source.reader;
                reader.setRequestedSchema(projection);
                var columns = new ColumnIOFactory().getColumnIO(projection, source.schema, true);
                int instrument = hasInstrument ? projection.getFieldIndex(instrumentName) : -1;
                int timeColumn = hasTime ? projection.getFieldIndex(timeName) : -1;
                int[] fields = in.selected().stream().mapToInt(projection::getFieldIndex).toArray();
                var days = new TreeSet<>(candidate.days());
                var wantedDayStrings = new LinkedHashSet<String>();
                for (var d : days) wantedDayStrings.add(d.toString());
                var groupRowCounts = new ArrayList<Long>(reader.getRowGroups().size());
                long totalFileRows = 0;
                for (var block : reader.getRowGroups()) {
                    long rc = block.getRowCount();
                    groupRowCounts.add(rc);
                    totalFileRows += rc;
                }
                var rowSpans = ArchiveRowIndex.resolveRowSpans(candidate.rowDescriptor(), totalFileRows);
                boolean explicitOrder = rowSpans != null;
                Map<Integer, List<ArchiveRowIndex.GroupSlice>> slicesByGroup = null;
                if (explicitOrder) {
                    slicesByGroup = new LinkedHashMap<>();
                    for (var slice : ArchiveRowIndex.slicesForDays(rowSpans, wantedDayStrings, groupRowCounts)) {
                        slicesByGroup.computeIfAbsent(slice.group(), ignored -> new ArrayList<>()).add(slice);
                    }
                }
                boolean staticNoTime = !explicitOrder && !hasTime;
                if (countAll) for (String name : in.selected()) types.put(name, source.schema.getType(name).toString());
                for (int group = 0; group < reader.getRowGroups().size(); group++) {
                    if (explicitOrder) {
                        var groupSlices = slicesByGroup.get(group);
                        if (groupSlices == null || groupSlices.isEmpty()) continue;
                        if (!mayMatch(reader.getRowGroups().get(group), instrumentName, timeName,
                                symbols, days, stamp, zone, first, last, false)) continue;
                    } else if (!mayMatch(reader.getRowGroups().get(group), instrumentName, timeName,
                            symbols, days, stamp, zone, first, last, !staticNoTime)) {
                        continue;
                    }
                    boolean[] rowMask = null;
                    if (explicitOrder) {
                        var groupSlices = slicesByGroup.get(group);
                        int gRows = Math.toIntExact(groupRowCounts.get(group));
                        boolean whole = groupSlices.size() == 1
                                && groupSlices.get(0).localStart() == 0
                                && groupSlices.get(0).rowCount() == gRows;
                        if (!whole) rowMask = ArchiveRowIndex.groupMask(groupSlices, gRows);
                    }
                    try (var pages = reader.readRowGroup(group)) {
                        var records = columns.getRecordReader(pages, new GroupRecordConverter(projection));
                        for (long i = 0; i < pages.getRowCount(); i++) {
                            var row = records.read();
                            if (rowMask != null && !rowMask[(int) i]) continue;
                            if (hasInstrument) {
                                if (row.getFieldRepetitionCount(instrument) == 0)
                                    throw new IOException("Parquet contains missing time or instrument keys");
                                String symbol = row.getString(instrument, 0);
                                if (symbol.isEmpty()) throw new IOException("Parquet contains missing time or instrument keys");
                                if (!in.instruments().isEmpty() && !in.instruments().contains(symbol)) continue;
                            }
                            if (hasTime) {
                                if (row.getFieldRepetitionCount(timeColumn) == 0)
                                    throw new IOException("Parquet contains missing time or instrument keys");
                                LocalDate day = null;
                                if (timestamps) {
                                    Instant moment = ParquetJson.instant(row.getLong(timeColumn, 0), stamp.getUnit());
                                    if ((first != null && moment.isBefore(first)) || (last != null && moment.isAfter(last)))
                                        continue;
                                    if (!explicitOrder) day = moment.atZone(zone).toLocalDate();
                                } else if (!explicitOrder) {
                                    day = LocalDate.ofEpochDay(row.getInteger(timeColumn, 0));
                                }
                                if (!explicitOrder && !candidate.days().contains(day)) continue;
                            }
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
        if (countAll) return Map.of("projection", in.selected(), "dtypes", types, "records", rows, "total_rows",total);
        return Map.of("records", rows, "hasMore", false);
    }

    private Map<String, Object> lookupPackageDescriptor(Path root, String filePath, String infoHash) {
        if (catalog == null || filePath == null || !filePath.startsWith("data/") || !filePath.endsWith(".parquet")) {
            return null;
        }
        String relDescriptor = filePath.substring("data/".length()) + ".json";
        try {
            var desc = catalog.packageFile(root, relDescriptor);
            Object declaredHash = desc.get("info_hash");
            if (infoHash != null && declaredHash != null && !infoHash.equals(declaredHash)) {
                return null;
            }
            return desc;
        } catch (IOException | IllegalArgumentException missing) {
            return null;
        }
    }

    private static boolean mayMatch(BlockMetaData group, String instrument, String time,
                                    TreeSet<Binary> symbols, TreeSet<LocalDate> days,
                                    LogicalTypeAnnotation.TimestampLogicalTypeAnnotation timestamp,
                                    ZoneId zone, Instant first, Instant last, boolean filterByArchiveDate) {
        if (group.getRowCount() == 0 || days.isEmpty()) return false;
        for (var column : group.getColumns()) {
            var path = column.getPath().toArray();
            if (path.length != 1) continue;
            var stats = column.getStatistics();
            if (stats == null || !stats.hasNonNullValue() || !stats.isNumNullsSet() || stats.getNumNulls() != 0) continue;
            if (instrument != null && !instrument.isEmpty() && instrument.equals(path[0]) && !symbols.isEmpty()
                    && stats.genericGetMin() instanceof Binary min && stats.genericGetMax() instanceof Binary max) {
                var candidate = symbols.ceiling(min);
                if (candidate == null || Binary.lexicographicCompare(candidate, max) > 0) return false;
            }
            if (time == null || time.isEmpty() || !time.equals(path[0])) continue;
            if (timestamp == null && filterByArchiveDate && stats.genericGetMin() instanceof Integer min && stats.genericGetMax() instanceof Integer max) {
                var day = days.ceiling(LocalDate.ofEpochDay(min));
                if (day == null || day.toEpochDay() > max) return false;
            } else if (timestamp != null && stats.genericGetMin() instanceof Long min && stats.genericGetMax() instanceof Long max) {
                var from = ParquetJson.instant(min, timestamp.getUnit());
                var to = ParquetJson.instant(max, timestamp.getUnit());
                if (first != null && to.isBefore(first) || last != null && from.isAfter(last)) return false;
                if (filterByArchiveDate && (to.isBefore(days.first().atStartOfDay(zone).toInstant())
                        || !from.isBefore(days.last().plusDays(1).atStartOfDay(zone).toInstant()))) return false;
            }
        }
        return true;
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
        return stamp.size() == evidence.size()
                && org.freequantdb.infrastructure.filesystem.LocalFileEvidence.sameMtime(
                        stamp.modified().to(TimeUnit.NANOSECONDS), evidence.modified());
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
            if (descriptor.instrument() != null && !descriptor.instrument().isEmpty()
                    && !ParquetAccess.stringKey(schema.getType(descriptor.instrument()), arrow.get(descriptor.instrument())))
                throw new IOException("Parquet instrument key must be a string");
            if (descriptor.time() != null && !descriptor.time().isEmpty()
                    && !ParquetAccess.timeKey(schema.getType(descriptor.time()), arrow.get(descriptor.time())))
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
                if (!evidence.identity().matches("[0-9a-f]{40}|sha256-[0-9a-f]{64}"))
                    throw new IOException("Invalid local package identity");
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
                    if (!digest(path,before).equals(evidence.sha256()))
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

        private static final Map<ParquetAccess.Stamp,String> hashes = new LinkedHashMap<>(16, .75f, true);

        private static String digest(Path path, ParquetAccess.Stamp stamp) throws IOException {
            // Only Unix stamps include change time in addition to inode, size and modification time.
            boolean reusable = stamp.key() != null && path.getFileSystem().supportedFileAttributeViews().contains("unix");
            if (reusable) synchronized (hashes) {
                String cached = hashes.get(stamp);
                if (cached != null) return cached;
            }
            var value = HexFormat.of().formatHex(FileOperations.digest(path));
            if (!stamp.equals(ParquetAccess.Stamp.read(path))) throw new ChangedSnapshot(path.getFileName().toString());
            if (reusable) synchronized (hashes) {
                hashes.put(stamp,value);
                if (hashes.size() > 256) hashes.remove(hashes.keySet().iterator().next());
            }
            return value;
        }

        @Override public void close() throws IOException {
            try (reader) {
                if (!before.equals(ParquetAccess.Stamp.read(path)))
                    throw new ChangedSnapshot(name);
            }
        }
    }
}
