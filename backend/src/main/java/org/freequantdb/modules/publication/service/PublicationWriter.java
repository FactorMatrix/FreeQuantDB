package org.freequantdb.modules.publication.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.modules.catalog.service.PublicationPolicy;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.sqlite.RootFileLock;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.service.ScopeBounds;
import org.freequantdb.modules.market.service.MarketDefinitions;
import org.freequantdb.modules.query.vo.MarketRegistryView;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.schema.MessageType;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.infrastructure.parquet.ParquetAccess;
import org.freequantdb.infrastructure.parquet.ParquetConcatenator;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;
import org.freequantdb.modules.storage.service.SnapshotFiles;

import static org.freequantdb.modules.catalog.model.CatalogManifest.require;
import static org.freequantdb.modules.catalog.service.CatalogPresentation.object;

import jakarta.annotation.PreDestroy;

import org.springframework.stereotype.Service;

import java.io.*;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Drive publication and signed archive reconstruction. A codec callback writes only the pinned
 * Arrow/Parquet bytes.
 */
@Service
public class PublicationWriter {
    private final PublicationCodec bridge;
    private final PublicationSpool spool;
    private final PublicationRelease release;
    private final PublicationSources sources;
    private final PublicationPolicy policy;
    private final DatasetRegistryApi registry;
    private final MarketDefinitions definitions;
    private final MarketRegistryView contracts;
    private final AsyncOperations jobs;
    private final ExecutorService writers = Executors.newFixedThreadPool(2);

    public PublicationWriter(
            PublicationCodec bridge,
            PublicationSpool spool,
            PublicationRelease release,
            PublicationSources sources,
            PublicationPolicy policy,
            DatasetRegistryApi registry,
            MarketDefinitions definitions,
            MarketRegistryView contracts,
            AsyncOperations jobs) {
        this.bridge = bridge;
        this.spool = spool;
        this.release = release;
        this.sources = sources;
        this.policy = policy;
        this.registry = registry;
        this.definitions = definitions;
        this.contracts = contracts;
        this.jobs = jobs;
    }

    @SdkOperation("publication.run")
    public CompletableFuture<Map<String,Object>> publicationRun(Map<String, Object> args) {
        return jobs.io(writers, () -> Map.of("value", run(args)));
    }

    @SdkOperation("publication.encode")
    public CompletableFuture<Map<String,Object>> publicationEncode(Map<String, Object> args) {
        return jobs.io(writers, () -> {
            Path path = Path.of((String)args.get("path")).toAbsolutePath();
            var codec = new Codec((String)args.get("callback"));
            List<String> days = feed(path.getParent(), codec, false);
            encode(path, days, Boolean.TRUE.equals(args.get("daily")), (String)args.get("timezone"), true, codec);
            return Map.of("done", true);
        });
    }

    private class Codec {
        final String callback;

        Codec(String callback) {
            this.callback = callback;
        }

        Map<String, Object> request(String action, Map<String, Object> args) throws IOException {
            var command = new HashMap<>(args);
            command.put("callback", callback);
            command.put("action", action);
            var reply = bridge.invoke(command);
            if (reply.status() != 200)
                throw new IOException(
                        reply.value() instanceof Map<?, ?> err
                                ? Objects.toString(err.get("error"), "Publication codec failed")
                                : "Publication codec is unavailable");
            return reply.value() instanceof Map<?, ?>
                    ? CatalogManifest.map(reply.value())
                    : Map.of();
        }
    }

    private static List<String> feed(Path directory, Codec codec, boolean single)
            throws IOException {
        var days = new ArrayList<String>();
        Path incoming = directory.resolve("incoming.arrow");
        do {
            var result =
                    codec.request(
                            "next",
                            Map.of("output", incoming.toString(), "number", days.size() + 1));
            if (!result.containsKey("day")) break;
            String day = (String) result.get("day");
            require(CatalogManifest.date(day) != null, "Invalid trading day in publication codec");
            if (!Files.isRegularFile(incoming, LinkOption.NOFOLLOW_LINKS))
                throw new IOException("Publication codec did not produce its Arrow input");
            Path target = directory.resolve("day-" + day + ".arrow");
            if (Files.exists(target, LinkOption.NOFOLLOW_LINKS))
                throw new IllegalArgumentException(
                        "Trading-day input repeated; merge batches before publishing");
            Files.move(incoming, target);
            days.add(day);
        } while (!single);
        return days;
    }

    private Map<String, Object> encode(
            Path file,
            List<String> days,
            boolean daily,
            String timezone,
            boolean persistManifest,
            Codec codec)
            throws IOException {
        Path directory = file.getParent();
        codec.request(
                "open",
                Map.of("path", file.toString(), "rows_per_group", PublicationSpool.GROUP_ROWS));
        try {
            var manifest =
                    spool.encode(
                            directory,
                            days,
                            daily,
                            timezone,
                            persistManifest,
                            parts -> {
                                codec.request("write", Map.of("parts", parts));
                            });
            var close = new HashMap<String, Object>();
            close.put("minute_index", manifest.get("minute_index"));
            codec.request("close", close);
            if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS))
                throw new IOException("Publication codec did not produce its Parquet file");
            return manifest;
        } catch (IOException | RuntimeException failure) {
            try {
                codec.request("abort", Map.of());
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> run(Map<String, Object> args) throws IOException {
        var root = Path.of((String) args.get("root")).toRealPath();
        var guard = WorkerRoot.forNativeSession(root);
        var database = LocalFileEvidence.checked(root, ".state/state/index.sqlite3");
        String scope = CatalogManifest.requireScope(args),
                kind = (String) args.get("kind");
        boolean aggregate = Boolean.TRUE.equals(args.get("aggregate")),
                complete = Boolean.TRUE.equals(args.get("complete"));
        String requestedPeriod = (String) args.get("period");
        var options =
                CatalogManifest.map(
                        policy.publicationBegin(Map.of(
                                        "kind",
                                        kind,
                                        "complete",
                                        args.get("complete"),
                                        "aggregate",
                                        aggregate,
                                        "has_period",
                                        requestedPeriod != null && !requestedPeriod.isEmpty())));
        var schema =
                CatalogManifest.map(
                        registry.registryDataset(Map.of("path", database.toString(), "id", scope)));
        if (schema == null) throw new IllegalArgumentException("Unregistered dataset scope: " + scope);
        var resolvedFields = CatalogManifest.map(schema.get("fields"));
        if (resolvedFields == null || resolvedFields.isEmpty())
            throw new IllegalArgumentException("Dataset schema declares no fields: " + scope);
        boolean daily = resolvedFields.containsKey("trading_date");
        var base = new LinkedHashMap<>(args);
        base.put("scope", scope);
        if (args.get("as_of") != null) base.put("as_of",ScopeBounds.resolve(Map.of("start_date",args.get("as_of"))).first());
        base.put("fields", List.copyOf(resolvedFields.keySet()));
        var keys = new ArrayList<Object>(2);
        keys.add(schema.get("instrument_column"));
        keys.add(schema.get("time_column"));
        base.put("keys", keys);
        Object calendar = schema.get("calendar") instanceof List<?> cal ? cal : List.of();
        base.put("calendar", calendar);
        for (String k : List.of("timezone", "source", "license", "synthetic"))
            base.put(k, schema.get(k));
        base.put("schema_hash", contracts.hash(schema));
        base.put("sealed", complete);
        var codec = new Codec((String) args.get("callback"));
        var source = new LinkedHashMap<String, Object>();
        source.put("schema", schema);
        source.put("scope", scope);
        source.put("daily", daily);
        if (aggregate) {
            var selection =
                    Map.<String, Object>of(
                            "root",
                            root.toString(),
                            "scope",
                            scope,
                            "period",
                            requestedPeriod,
                            "kinds",
                            options.get("sources"));
            var input = new HashMap<>(base);
            input.putAll(selection);
            var sourceEntries = sources.entries(database, selection);
            var plan = sources.plan(root, database, sourceEntries, input);
            base.put("expected", plan.get("digests"));
            base.put("heads", List.copyOf((Collection<?>) plan.get("heads")));
            base.put("selection", selection);
            if (CatalogManifest.ROLLUP_ARROW.equals(args.get("pyarrow"))
                    && CatalogManifest.ROLLUP_ARROW.equals(args.get("cpp")))
                base.put(
                        "rollup",
                        Map.of(
                                "format",
                                CatalogManifest.ROLLUP_FORMAT,
                                "pyarrow",
                                CatalogManifest.ROLLUP_ARROW,
                                "piece_size",
                                CatalogManifest.ROLLUP_PIECE_SIZE,
                                "inputs",
                                plan.get("inputs")));
            return runAggregate(
                    root, guard, scope, requestedPeriod, schema, base, codec, sourceEntries,
                    (List<Map<String, Object>>) plan.get("inputs"), complete, args);
        }
        codec.request("source", source);
        var entries = new ArrayList<>();
        boolean eachDay = Boolean.TRUE.equals(options.get("daily"));
        if (!eachDay) CatalogManifest.bounds(requestedPeriod);
        var staging = LocalFileEvidence.checked(root, ".state/staging");
        Files.createDirectories(staging);
        do {
            Path work = Files.createTempDirectory(staging, "market-publish-");
            try {
                var days = feed(work, codec, eachDay);
                if (days.isEmpty()) break;
                String period = eachDay ? days.get(0).replace("-", "") : requestedPeriod;
                require(
                        !eachDay || requestedPeriod == null || requestedPeriod.equals(period),
                        "Source trading day differs from requested daily period");
                Path path =
                        work.resolve(
                                Path.of(CatalogManifest.filePath(scope, period))
                                        .getFileName());
                var manifest =
                        encode(
                                path,
                                days,
                                daily,
                                (String) schema.get("timezone"),
                                false,
                                codec);
                var request = new LinkedHashMap<>(base);
                request.putAll(manifest);
                var evidence = new HashMap<String, Object>();
                if (complete) {
                    var instruments = object(schema, "instruments");
                    for (String day : days)
                        if (instruments.containsKey(day)) evidence.put(day, instruments.get(day));
                }
                request.put("instruments", evidence);
                request.put("path", path.toString());
                request.put("period", period);
                request.put("published_at", Instant.now().toString());
                guard.checked();
                try (var ignored =
                        RootFileLock.acquire(
                                LocalFileEvidence.checked(root, ".state/state/publication.lock"),60)) {
                    var prepared = release.prepare(root, request);
                    var entry = object(prepared, "entry");
                    if (Boolean.TRUE.equals(prepared.get("staged"))
                            && Boolean.TRUE.equals(args.get("verify_seed")))
                        codec.request("verify", Map.of("entry", entry));
                    request.putAll(prepared);
                    entries.add(release.finish(guard.checked(), request).get("value"));
                }
            } finally {
                if (guard.available()) removeWork(work);
            }
        } while (eachDay);
        require(!entries.isEmpty(), "No market records to publish");
        return Map.of(
                "entries",
                entries,
                "synthetic",
                schema.get("synthetic"),
                "external_publication",
                false);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> runAggregate(
            Path root,
            WorkerRoot guard,
            String scope,
            String requestedPeriod,
            Map<String, Object> schema,
            Map<String, Object> base,
            Codec codec,
            Map<String, Map<String, Object>> sourceEntries,
            List<Map<String, Object>> planInputs,
            boolean complete,
            Map<String, Object> args) throws IOException {
        CatalogManifest.bounds(requestedPeriod);
        require(planInputs != null && !planInputs.isEmpty(), "No market records to publish");
        var staging = LocalFileEvidence.checked(root, ".state/staging");
        Files.createDirectories(staging);
        Path work = Files.createTempDirectory(staging, "market-aggregate-");
        try {
            var inputPaths = new ArrayList<Path>(planInputs.size());
            var digests = new LinkedHashMap<String, Object>();
            var groups = new LinkedHashMap<String, List<Integer>>();
            Map<String, Map<String, Long>> counts = new LinkedHashMap<>();
            var symbols = new TreeSet<String>();
            int rgOffset = 0;

            for (int idx = 0; idx < planInputs.size(); idx++) {
                var item = planInputs.get(idx);
                String hash = (String) item.get("info_hash");
                String expectedSha = (String) item.get("sha256");
                String childPeriod = (String) item.get("period");
                var entry = sourceEntries.get(hash);
                require(entry != null, "Missing verified source entry for aggregation: " + childPeriod);
                Path file = resolveVerifiedInput(root, entry, expectedSha);
                var footer = ParquetAccess.footer(file);
                int childRgs = footer.getBlocks().size();

                var childDigests = object(entry, "daily_sources");
                digests.putAll(childDigests);
                if (entry.get("symbols") instanceof List<?> syms) {
                    for (Object sym : syms) if (sym instanceof String s) symbols.add(s);
                }
                var childGroups = object(entry, "day_groups");
                if (!childGroups.isEmpty()) {
                    for (var gEntry : childGroups.entrySet()) {
                        String day = gEntry.getKey();
                        var shifted = new ArrayList<Integer>();
                        long dayRows = 0L;
                        for (Object rawRg : (List<?>) gEntry.getValue()) {
                            int localRg = ((Number) rawRg).intValue();
                            shifted.add(localRg + rgOffset);
                            dayRows += footer.getBlocks().get(localRg).getRowCount();
                        }
                        groups.put(day, shifted);
                        counts.put(day, Map.of("_total", dayRows));
                    }
                } else {
                    var minuteRows = ParquetConcatenator.minuteIndexDayRows(footer);
                    if (minuteRows != null && !minuteRows.isEmpty()) {
                        int running = rgOffset;
                        var childDays = new ArrayList<>(minuteRows.keySet());
                        for (String day : childDays) {
                            groups.put(day, List.of(running++));
                            counts.put(day, Map.of("_total", minuteRows.get(day)));
                        }
                    } else {
                        String day = (String) entry.get("trading_date");
                        var shifted = new ArrayList<Integer>(childRgs);
                        long dayRows = 0L;
                        for (int r = 0; r < childRgs; r++) {
                            shifted.add(rgOffset + r);
                            dayRows += footer.getBlocks().get(r).getRowCount();
                        }
                        groups.put(day, shifted);
                        counts.put(day, Map.of("_total", dayRows));
                    }
                }
                rgOffset += childRgs;
                inputPaths.add(file);
                codec.request("progress", Map.of(
                        "number", idx + 1, "total", planInputs.size(), "period", childPeriod));
            }

            Path target = work.resolve(
                    Path.of(CatalogManifest.filePath(scope, requestedPeriod)).getFileName());
            var concat = ParquetConcatenator.concatenate(inputPaths, target);
            require(concat.rowGroups() == rgOffset, "Concatenated row-group count mismatch");
            if (complete) {
                String instrumentCol = schema.get("instrument_column") instanceof String ic && !ic.isBlank()
                        ? ic : "instrument";
                counts = instrumentCountsByDay(target, groups, instrumentCol);
            }

            var request = new LinkedHashMap<>(base);
            request.put("digests", digests);
            request.put("groups", groups);
            request.put("counts", counts);
            request.put("rows", concat.rows());
            request.put("symbols", List.copyOf(symbols));

            var evidence = new HashMap<String, Object>();
            if (complete) {
                var instruments = object(schema, "instruments");
                for (String day : groups.keySet()) {
                    if (instruments.containsKey(day)) evidence.put(day, instruments.get(day));
                }
            }
            request.put("instruments", evidence);
            request.put("path", target.toString());
            request.put("period", requestedPeriod);
            request.put("published_at", Instant.now().toString());
            guard.checked();
            Object publishedEntry;
            try (var ignored =
                    RootFileLock.acquire(
                            LocalFileEvidence.checked(root, ".state/state/publication.lock"), 60)) {
                var prepared = release.prepare(root, request);
                var entry = object(prepared, "entry");
                if (Boolean.TRUE.equals(prepared.get("staged"))
                        && Boolean.TRUE.equals(args.get("verify_seed")))
                    codec.request("verify", Map.of("entry", entry));
                request.putAll(prepared);
                publishedEntry = release.finish(guard.checked(), request).get("value");
            }
            return Map.of(
                    "entries",
                    List.of(publishedEntry),
                    "synthetic",
                    schema.get("synthetic"),
                    "external_publication",
                    false);
        } finally {
            if (guard.available()) removeWork(work);
        }
    }

    private static Path resolveVerifiedInput(Path root, Map<String, Object> entry, String expectedSha)
            throws IOException {
        for (Path candidate : List.of(SnapshotFiles.immutable(root, entry), SnapshotFiles.visible(root, entry))) {
            if (!Files.isRegularFile(candidate, LinkOption.NOFOLLOW_LINKS)) continue;
            var before = LocalFileEvidence.stamp(candidate);
            if (before == null) continue;
            String actual = HexFormat.of().formatHex(FileOperations.digest(candidate));
            var after = LocalFileEvidence.stamp(candidate);
            if (expectedSha.equals(actual) && before.equals(after)) {
                return candidate;
            }
        }
        throw new IllegalArgumentException("Matching local rollup input is unavailable: " + entry.get("period"));
    }

    private static Map<String, Map<String, Long>> instrumentCountsByDay(
            Path file, Map<String, List<Integer>> groups, String instrumentColumn) throws IOException {
        var result = new LinkedHashMap<String, Map<String, Long>>();
        try (var reader = ParquetAccess.open(file)) {
            MessageType physical = reader.getFileMetaData().getSchema();
            if (!physical.containsField(instrumentColumn)) {
                var blocks = reader.getRowGroups();
                for (var entry : groups.entrySet()) {
                    long total = 0L;
                    for (int rg : entry.getValue()) total += blocks.get(rg).getRowCount();
                    result.put(entry.getKey(), Map.of("_total", total));
                }
                return result;
            }
            var projection = new MessageType(physical.getName(), List.of(physical.getType(instrumentColumn)));
            reader.setRequestedSchema(projection);
            var columns = new ColumnIOFactory().getColumnIO(projection, physical, true);
            for (var entry : groups.entrySet()) {
                var perSymbol = new LinkedHashMap<String, Long>();
                for (int rg : entry.getValue()) {
                    var block = reader.getRowGroups().get(rg);
                    if (block.getRowCount() == 0) continue;
                    try (var pages = reader.readRowGroup(rg)) {
                        var records = columns.getRecordReader(pages, new GroupRecordConverter(projection));
                        for (long i = 0; i < pages.getRowCount(); i++) {
                            var row = records.read();
                            if (row.getFieldRepetitionCount(0) != 0) {
                                perSymbol.merge(row.getValueToString(0, 0), 1L, Long::sum);
                            }
                        }
                    }
                }
                result.put(entry.getKey(), perSymbol);
            }
        }
        return result;
    }

    private static void removeWork(Path work) throws IOException {
        Files.walkFileTree(
                work,
                new SimpleFileVisitor<>() {
                    @Override
                    public FileVisitResult visitFile(Path file, BasicFileAttributes attrs)
                            throws IOException {
                        Files.delete(file);
                        return FileVisitResult.CONTINUE;
                    }

                    @Override
                    public FileVisitResult postVisitDirectory(Path dir, IOException err)
                            throws IOException {
                        if (err != null) throw err;
                        Files.delete(dir);
                        return FileVisitResult.CONTINUE;
                    }
                });
    }

    @PreDestroy
    void close() {
        writers.shutdownNow();
    }
}
