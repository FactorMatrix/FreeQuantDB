package org.freequantdb.modules.validation.service;

import org.freequantdb.modules.market.service.MarketDefinitions;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.service.ScopeBounds;

import static org.freequantdb.modules.market.service.AuditCoverage.*;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.springframework.stereotype.Service;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.time.format.DateTimeParseException;
import java.util.*;

/** Normalize primary keys, retain signed source-date evidence and grade native DataFrame input. */
@Service
public class FrameQuality {
    private final MarketDefinitions definitions;
    private final ObjectMapper mapper;
    private final AsyncOperations jobs;

    public FrameQuality(MarketDefinitions definitions, ObjectMapper mapper, AsyncOperations jobs) {
        this.definitions = definitions;
        this.mapper = mapper;
        this.jobs = jobs;
    }

    @SdkOperation("frame_quality.shape")
    public String frameQualityShape(Map<String, Object> args) {
        return shape(args);
    }

    @SdkOperation("frame_quality.inspect")
    public java.util.concurrent.CompletableFuture<Map<String,Object>> frameQualityInspect(Map<String, Object> args) {
        return jobs.submit(
                () -> {
                    try {
                        return Map.of("result", inspect(args));
                    } catch (IOException e) {
                        throw new UncheckedIOException(e.getMessage(), e);
                    }
                });
    }

    private String shape(Map<String, Object> args) {
        var actual = new TreeSet<>(strings(args.get("actual")));
        var expected = new TreeSet<>(strings(args.get("expected")));
        if (!actual.equals(expected)) {
            var missing = new TreeSet<>(expected);
            missing.removeAll(actual);
            actual.removeAll(expected);
            throw new IllegalArgumentException(
                    "Schema fields: missing=" + names(missing) + ", undeclared=" + names(actual));
        }
        for (String name : List.of("explicit", "attribute", "partition", "column"))
            if (Boolean.TRUE.equals(args.get(name))) return name;
        return "none";
    }

    private static String names(Collection<String> names) {
        return names.stream().map(s -> "'" + s + "'").toList().toString();
    }

    private Map<String, Object> inspect(Map<String, Object> args) throws IOException {
        var schema = map(args.get("schema"));
        String frequency = (String) args.get("frequency"), dataset = (String) schema.get("id");
        String operation = (String) args.get("mode"), source = (String) args.get("source");
        int count = ((Number) args.get("rows")).intValue();
        boolean normalize = !operation.equals("errors"),
                grade = !operation.equals("normalize"),
                daily = frequency.equals("1d");
        var fields = new ArrayList<>(definitions.fieldsFor(schema, dataset, frequency).keySet());
        var spec =
                grade
                        ? mapper.convertValue(
                                definitions.qualitySpec(
                                        dataset,
                                        frequency,
                                        "0001-01-01",
                                        "9999-12-31",
                                        false,
                                        schema,
                                        strings(args.get("plugins")),
                                        map(args.get("contract"))),
                                MarketDayQuality.Spec.class)
                        : null;
        if (args.get("proof_count") instanceof Number n && n.longValue() != count)
            throw new IllegalArgumentException(
                    "trading_dates metadata must contain one reliable source trading day per row");
        try (var allocator = new RootAllocator();
                var input =
                        args.get("path") instanceof String path
                                ? Files.newInputStream(Path.of(path))
                                : new ByteArrayInputStream(
                                        Base64.getDecoder().decode((String) args.get("ipc")));
                var reader = new ArrowStreamReader(input, allocator);
                var table = new Rows(count, fields, daily, source, args)) {
            while (reader.loadNextBatch()) table.add(reader.getVectorSchemaRoot(), allocator);
            if (table.seen != count)
                throw new IOException("Frame row count differs from its Arrow stream");
            var sorted = table.sort();
            var order = new int[count];
            int kept = 0;
            boolean duplicate = false, changed = false;
            for (int i = 0; i < count; i++) {
                int row = sorted == null ? i : sorted[i];
                if (i > 0 && table.compare(sorted == null ? i - 1 : sorted[i - 1], row) == 0) {
                    duplicate = true;
                    if (normalize) {
                        if (!table.equal(row, order[kept - 1]))
                            throw new IllegalArgumentException(
                                    "conflicting duplicate primary key: "
                                            + table.symbol[row]
                                            + ", "
                                            + table.timeLabel(row));
                        continue;
                    }
                }
                if (normalize) {
                    changed |= kept != row;
                    order[kept++] = row;
                }
            }
            if (!normalize) {
                kept = count;
                order = null;
            }
            var result = new LinkedHashMap<String, Object>();
            if (normalize && (changed || kept < count)) {
                if (args.get("output") instanceof String out) {
                    try (var stream =
                            new DataOutputStream(
                                    new BufferedOutputStream(
                                            Files.newOutputStream(
                                                    Path.of(out),
                                                    StandardOpenOption.CREATE_NEW)))) {
                        for (int i = 0; i < kept; i++) stream.writeInt(order[i]);
                    }
                    result.put("ordered", true);
                } else result.put("order", Arrays.copyOf(order, kept));
            }
            result.put("aliases", table.aliases);
            if (source.equals("partition")) result.put("partition", table.partition);
            if (grade)
                result.putAll(
                        table.grade(
                                order,
                                kept,
                                spec,
                                daily,
                                Boolean.TRUE.equals(args.get("check_units")),
                                normalize ? false : duplicate,
                                args));
            return result;
        }
    }

    private static class Rows implements AutoCloseable {
        final List<VectorSchemaRoot> batches = new ArrayList<>();
        final List<Integer> first = new ArrayList<>();
        final List<String> names;
        final boolean daily;
        final String source, partition;
        final String[] symbol, days;
        final long[] time;
        final BitSet nullTime = new BitSet();
        final int[] batchByRow;
        final Map<String, String> symbols = new HashMap<>(),
                canonical = new HashMap<>(),
                aliases = new LinkedHashMap<>();
        int seen;
        byte[] previousBytes;
        String previousSymbol;

        Rows(int size, List<String> names, boolean daily, String source, Map<String, Object> args) {
            this.daily = daily;
            this.names = names;
            this.source = source;
            this.partition = canonicalDate((String) args.get("partition"));
            symbol = new String[size];
            time = new long[size];
            batchByRow = new int[size];
            days = source.equals("none") ? null : new String[size];
        }

        private static String canonicalDate(String text) {
            if (text == null) return null;
            return ScopeBounds.resolve(Map.of("start_date", text)).first();
        }

        void add(VectorSchemaRoot raw, RootAllocator allocator) throws IOException {
            int n = raw.getRowCount();
            if (n > symbol.length - seen) throw new IOException("Excess rows in frame");
            var vectors = new ArrayList<FieldVector>();
            for (var vector : raw.getFieldVectors()) {
                var pair = vector.getTransferPair(allocator);
                pair.transfer();
                vectors.add((FieldVector) pair.getTo());
            }
            var batch = new VectorSchemaRoot(raw.getSchema(), vectors, n);
            int batchIndex = batches.size();
            first.add(seen);
            batches.add(batch);
            var ids = (VarCharVector) batch.getVector(0);
            var stamps = batch.getVector(1);
            boolean vectorProof = !source.equals("none") && !source.equals("partition");
            var labels = vectorProof ? (VarCharVector) batch.getVector(names.size()) : null;
            for (int i = 0; i < n; i++, seen++) {
                batchByRow[seen] = batchIndex;
                if (!ids.isNull(i)) {
                    if (!same(ids, i, previousBytes)) {
                        previousBytes = ids.get(i);
                        previousSymbol =
                                symbols.computeIfAbsent(
                                        new String(previousBytes, StandardCharsets.UTF_8),
                                        key -> key);
                    }
                    symbol[seen] = previousSymbol;
                }
                if (stamps.isNull(i)) nullTime.set(seen);
                else
                    time[seen] =
                            daily
                                    ? ((DateDayVector) stamps).get(i)
                                    : ((TimeStampMicroTZVector) stamps).get(i);
                if (days == null) continue;
                if (!vectorProof) {
                    days[seen] = partition;
                    continue;
                }
                String value = labels.isNull(i) ? null : labels.getObject(i).toString();
                try {
                    if (value == null) throw new IllegalArgumentException();
                    String day = canonical.computeIfAbsent(value, Rows::canonicalDate);
                    if (day == null) throw new IllegalArgumentException();
                    if (!day.equals(value)) aliases.put(value, day);
                    days[seen] = day;
                } catch (IllegalArgumentException invalid) {
                    throw new IllegalArgumentException(
                            "Invalid source trading_date metadata at row " + seen + ": " + value);
                }
            }
        }

        private static boolean same(VarCharVector ids, int row, byte[] previous) {
            if (previous == null) return false;
            int start = ids.getStartOffset(row), length = ids.getEndOffset(row) - start;
            if (previous.length != length) return false;
            var bytes = ids.getDataBuffer();
            for (int i = 0; i < length; i++)
                if (previous[i] != bytes.getByte(start + i)) return false;
            return true;
        }

        static int compareText(String a, String b) {
            if (a == b) return 0;
            if (a == null) return 1;
            if (b == null) return -1;
            for (int i = 0, j = 0; i < a.length() && j < b.length(); ) {
                int x = a.codePointAt(i), y = b.codePointAt(j);
                if (x != y) return Integer.compare(x, y);
                i += Character.charCount(x);
                j += Character.charCount(y);
            }
            return Integer.compare(a.length(), b.length());
        }

        int compare(int a, int b) {
            int bySymbol = compareText(symbol[a], symbol[b]);
            if (bySymbol != 0) return bySymbol;
            if (nullTime.get(a) != nullTime.get(b)) return nullTime.get(a) ? 1 : -1;
            return Long.compare(time[a], time[b]);
        }

        int[] sort() {
            int n = symbol.length, i = 1;
            while (i < n && compare(i - 1, i) <= 0) i++;
            if (i == n || n == 0) return null;
            int[] src = new int[n], dest = new int[n];
            for (i = 0; i < n; i++) src[i] = i;
            for (long width = 1; width < n; width *= 2) {
                for (long start = 0; start < n; start += width * 2) {
                    int l = (int) start,
                            m = (int) Math.min(n, start + width),
                            r = m,
                            e = (int) Math.min(n, start + 2 * width),
                            out = l;
                    while (l < m || r < e)
                        dest[out++] =
                                r == e || l < m && compare(src[l], src[r]) <= 0
                                        ? src[l++]
                                        : src[r++];
                }
                var tmp = src;
                src = dest;
                dest = tmp;
            }
            return src;
        }

        String timeLabel(int id) {
            if (nullTime.get(id)) return "missing";
            return daily ? LocalDate.ofEpochDay(time[id]).toString() : instant(time[id]).toString();
        }

        boolean equal(int x, int y) {
            if (days != null && !Objects.equals(days[x], days[y])) return false;
            int a = batchByRow[x], b = batchByRow[y];
            var left = batches.get(a);
            var right = batches.get(b);
            for (int col = 2; col < names.size(); col++) {
                double v = number(left, col, x - first.get(a)),
                        w = number(right, col, y - first.get(b));
                if (v != w && !(Double.isNaN(v) && Double.isNaN(w))) return false;
            }
            return true;
        }

        static double number(VectorSchemaRoot batch, int col, int row) {
            var field = (Float8Vector) batch.getVector(col);
            return field.isNull(row) ? Double.NaN : field.get(row);
        }

        static Instant instant(long micros) {
            return Instant.ofEpochSecond(
                    Math.floorDiv(micros, 1000000), Math.floorMod(micros, 1000000) * 1000L);
        }

        static class Window {
            final List<Instant[]> spans = new ArrayList<>();
            int naive;
            boolean outside;

            Window(List<MarketDayQuality.Session> sessions) {
                for (var w : sessions)
                    try {
                        spans.add(
                                new Instant[] {
                                    OffsetDateTime.parse(w.start()).toInstant(),
                                    OffsetDateTime.parse(w.end()).toInstant()
                                });
                    } catch (DateTimeParseException error) {
                        naive++;
                    }
            }

            void observe(Instant stamp) {
                if (outside) return;
                for (var window : spans)
                    if (stamp != null && !stamp.isBefore(window[0]) && !stamp.isAfter(window[1]))
                        return;
                outside = true;
            }
        }

        Map<String, Object> grade(
                int[] order,
                int count,
                MarketDayQuality.Spec spec,
                boolean daily,
                boolean checkUnits,
                boolean duplicate,
                Map<String, Object> args) {
            var nulls = new HashSet<String>();
            var nonfinite = new HashSet<String>();
            var negative = new HashSet<String>();
            var nonpositive = new HashSet<String>();
            var physicalDates = new HashMap<Long, String>();
            var dates = new TreeSet<String>();
            var windows = new TreeMap<String, Window>();
            var patterns = MarketDayQuality.patterns(spec);
            var valid = new HashMap<String, Boolean>();
            var diagnostics = new ArrayList<Map<String, Object>>();
            int open = names.indexOf("open"),
                    high = names.indexOf("high"),
                    low = names.indexOf("low"),
                    close = names.indexOf("close");
            boolean ohlc = true, conflict = false;
            for (int index = 0; index < count; index++) {
                int row = order == null ? index : order[index];
                int b = batchByRow[row], p = row - first.get(b);
                var batch = batches.get(b);
                if (symbol[row] == null) nulls.add("instrument");
                else if (!valid.computeIfAbsent(
                        symbol[row],
                        code -> {
                            int dot = code.lastIndexOf('.');
                            var pattern = dot < 0 ? null : patterns.get(code.substring(dot + 1));
                            return pattern != null
                                    && pattern.matcher(code.substring(0, dot)).matches();
                        })) diagnostics.add(Map.of("row", index, "value", symbol[row]));
                if (nullTime.get(row)) nulls.add(names.get(1));
                for (int col = 2; col < names.size(); col++) {
                    double value = number(batch, col, p);
                    if (Double.isNaN(value)) nulls.add(names.get(col));
                    else {
                        if (!Double.isFinite(value)) nonfinite.add(names.get(col));
                        if (value < 0) negative.add(names.get(col));
                        if (value <= 0) nonpositive.add(names.get(col));
                    }
                }
                if (ohlc) {
                    double o = number(batch, open, p),
                            h = number(batch, high, p),
                            l = number(batch, low, p),
                            c = number(batch, close, p);
                    ohlc =
                            !(h < MarketDayQuality.extreme(o, c, l, true)
                                    || l > MarketDayQuality.extreme(o, c, h, false));
                }
                String day = days == null ? null : days[row];
                if (day != null) dates.add(day);
                if (daily && !conflict)
                    conflict =
                            day == null
                                    || nullTime.get(row)
                                    || !physicalDates
                                            .computeIfAbsent(
                                                    time[row],
                                                    d -> LocalDate.ofEpochDay(d).toString())
                                            .equals(day);
                if (!daily
                        && day != null
                        && spec.sessions().containsKey(day)
                        && !spec.sessions().get(day).isEmpty())
                    windows.computeIfAbsent(day, d -> new Window(spec.sessions().get(d)))
                            .observe(nullTime.get(row) ? null : instant(time[row]));
            }
            var evidence =
                    new MarketQuality.Evidence(
                            spec.asset(),
                            daily ? "1d" : "1m",
                            count == 0,
                            names.stream().filter(nulls::contains).toList(),
                            spec.nullable(),
                            duplicate,
                            checkUnits,
                            spec.confirmed(),
                            spec.units(),
                            spec.volumeUnits(),
                            spec.amountUnits(),
                            spec.priceUnits(),
                            names.stream().filter(nonfinite::contains).toList(),
                            negative,
                            nonpositive,
                            spec.positiveFields(),
                            ohlc,
                            days != null,
                            conflict,
                            partition,
                            dates,
                            spec.calendar(),
                            windows.entrySet().stream()
                                    .map(
                                            w ->
                                                    new MarketQuality.Window(
                                                            w.getKey(),
                                                            w.getValue().naive,
                                                            w.getValue().outside))
                                    .toList(),
                            spec.rules(),
                            spec.plugins());
            var result = new LinkedHashMap<>(MarketQuality.evaluate(evidence));
            result.put("diagnostics", diagnostics);
            return result;
        }

        @Override
        public void close() {
            for (var batch : batches) batch.close();
        }
    }
}
