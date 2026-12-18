package org.freequantdb.modules.publication.service;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.service.CatalogPresentation;
import org.freequantdb.modules.catalog.service.ScopeBounds;
import org.freequantdb.modules.query.service.MinuteDayIndex;

import static org.freequantdb.modules.catalog.model.CatalogManifest.require;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.springframework.stereotype.Service;

import java.io.*;
import java.nio.file.*;
import java.util.*;

/**
 * Index physical input slices once. Only data and integral row offsets pass through the native
 * codec.
 */
@Service
public class PublicationInputIndex implements ManagementDomain {
    private static final int DAY_BUFFER = 32768, TOTAL_BUFFER = 8 * 1024 * 1024;
    private final PublicationInputs inputs;
    private final MinuteDayIndex minutes;
    private final AsyncOperations jobs;

    public PublicationInputIndex(
            PublicationInputs inputs, MinuteDayIndex minutes, AsyncOperations jobs) {
        this.inputs = inputs;
        this.minutes = minutes;
        this.jobs = jobs;
    }

    @Override
    public Set<String> operations() {
        return Set.of("publication.input_index");
    }

    @Override
    public Object handle(String op, Map<String, Object> args) {
        return jobs.submit(
                () -> {
                    try {
                        return Map.of("days", index(args));
                    } catch (IOException e) {
                        throw new UncheckedIOException(e.getMessage(), e);
                    }
                });
    }

    private List<String> index(Map<String, Object> args) throws IOException {
        String format = (String) args.get("format");
        String mode = (String) inputs.handle("publication.index_source", args);
        Path directory = Path.of((String) args.get("directory")).toRealPath();
        var sizes =
                PublicationPolicy.<Number>list(args, "sizes").stream()
                        .mapToLong(Number::longValue)
                        .toArray();
        long rows = 0;
        for (long n : sizes) {
            require(n >= 0, "Invalid input block length");
            rows = Math.addExact(rows, n);
        }
        if (format.equals("csv")
                && args.get("proof_count") instanceof Number n
                && rows != n.longValue())
            throw new IllegalArgumentException("Trading-day proof length does not match CSV rows");
        try (var files = new Spans(directory)) {
            if (format.equals("frame") || mode.equals("column") || mode.equals("rows")) {
                splitMarkers(files, sizes, format);
            } else if (mode.equals("period")) {
                String day = CatalogManifest.bounds(args.get("period")).start().toString();
                for (int group = 0; group < sizes.length; group++)
                    files.write(day, group, 0, sizes[group]);
            } else {
                var groups =
                        mode.equals("groups")
                                ? CatalogPresentation.object(args, "group_proof")
                                : CatalogManifest.map(
                                        minutes.handle(
                                                "minute_index.decode",
                                                Map.of(
                                                        "raw",
                                                        args.get("embedded_index"),
                                                        "count",
                                                        sizes.length,
                                                        "first",
                                                        "0001-01-01",
                                                        "last",
                                                        "9999-12-31")));
                var seen = new BitSet(sizes.length);
                for (var item : groups.entrySet()) {
                    String day = iso(item.getKey());
                    require(
                            item.getValue() instanceof List<?>,
                            "Invalid external trading-day row-group index");
                    long before = 0;
                    for (Object value : (List<?>) item.getValue()) {
                        if (!(value instanceof Integer i)
                                || i < 0
                                || i >= sizes.length
                                || seen.get(i)) throw badGroups();
                        seen.set(i);
                        before += sizes[i];
                        files.write(day, i, 0, sizes[i]);
                    }
                    require(before > 0, "External trading-day index contains no rows: " + day);
                }
                if (seen.cardinality() != sizes.length) throw badGroups();
            }
            return List.copyOf(files.days);
        }
    }

    private static IllegalArgumentException badGroups() {
        return new IllegalArgumentException(
                "External trading-day index must cover every input row group exactly once");
    }

    private static String iso(String date) {
        if (CatalogManifest.date(date) != null) return date;
        return ScopeBounds.resolve(Map.of("start_date", date)).first();
    }

    private static void splitMarkers(Spans files, long[] sizes, String format) throws IOException {
        int group = 0;
        long position = 0, first = 0;
        String current = null;
        var labels = new HashMap<String, String>();
        String mismatch =
                "Trading-day proof length does not match "
                        + (format.equals("csv") ? "CSV" : "Parquet")
                        + " rows";
        try (var mem = new RootAllocator();
                var input = Files.newInputStream(files.directory.resolve("markers.arrow"));
                var markers = new ArrowStreamReader(input, mem)) {
            while (markers.loadNextBatch()) {
                var batch = markers.getVectorSchemaRoot();
                var values = (VarCharVector) batch.getVector(0);
                var ends = (IntVector) batch.getVector(1);
                int prior = 0;
                for (int r = 0; r < batch.getRowCount(); r++) {
                    require(!values.isNull(r), "Invalid source trading_date metadata");
                    String day =
                            labels.computeIfAbsent(
                                    values.getObject(r).toString(), PublicationInputIndex::iso);
                    int end = ends.get(r);
                    require(end > prior, "Invalid source date run length");
                    long remain = end - prior;
                    prior = end;
                    while (remain > 0) {
                        while (group < sizes.length && position == sizes[group]) {
                            if (current != null)
                                files.write(current, group, first, position - first);
                            group++;
                            position = 0;
                            first = 0;
                            current = null;
                        }
                        require(group < sizes.length, mismatch);
                        if (!day.equals(current)) {
                            if (current != null)
                                files.write(current, group, first, position - first);
                            first = position;
                            current = day;
                        }
                        long amount = Math.min(remain, sizes[group] - position);
                        remain -= amount;
                        position += amount;
                    }
                }
            }
        }
        if (current != null) files.write(current, group, first, position - first);
        while (group < sizes.length && position == sizes[group]) {
            group++;
            position = 0;
        }
        require(group == sizes.length, mismatch);
    }

    private static class Spans implements AutoCloseable {
        final Path directory;
        final SortedSet<String> days = new TreeSet<>();
        final Set<String> written = new HashSet<>();
        final Map<String, Buffer> pending = new LinkedHashMap<>();
        int pendingBytes;

        record Buffer(ByteArrayOutputStream bytes, DataOutputStream rows) {
            static Buffer create() {
                var bytes = new ByteArrayOutputStream(128);
                return new Buffer(bytes, new DataOutputStream(bytes));
            }
        }

        Spans(Path directory) {
            this.directory = directory;
        }

        void write(String day, int group, long first, long count) throws IOException {
            if (count == 0) return;
            if (days.add(day))
                require(CatalogManifest.date(day) != null, "Invalid source trading date");
            var buffer = pending.computeIfAbsent(day, ignored -> Buffer.create());
            buffer.rows.writeInt(group);
            buffer.rows.writeLong(first);
            buffer.rows.writeLong(count);
            pendingBytes += 20;
            if (buffer.bytes.size() >= DAY_BUFFER) flush(day);
            if (pendingBytes >= TOTAL_BUFFER) drain();
        }

        void flush(String day) throws IOException {
            var buffer = pending.remove(day);
            try (var stream =
                    Files.newOutputStream(
                            directory.resolve("selection-" + day + ".bin"),
                            written.add(day)
                                    ? StandardOpenOption.CREATE_NEW
                                    : StandardOpenOption.APPEND,
                            StandardOpenOption.WRITE)) {
                buffer.bytes.writeTo(stream);
            }
            pendingBytes -= buffer.bytes.size();
        }

        void drain() throws IOException {
            for (String day : new ArrayList<>(pending.keySet())) flush(day);
        }

        @Override
        public void close() throws IOException {
            drain();
        }
    }
}
