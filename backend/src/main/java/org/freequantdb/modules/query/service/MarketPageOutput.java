package org.freequantdb.modules.query.service;

import org.apache.parquet.example.data.Group;

import java.io.IOException;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.util.*;

interface MarketOutput extends AutoCloseable {
    void project(List<String> projection);

    void append(Group row) throws IOException;

    void finish() throws IOException;

    void close() throws IOException;
}

/**
 * Keep just the requested page in memory. Never build an Arrow file or a DataFrame for a browser
 * query.
 */
final class MarketPageOutput implements MarketOutput {
    private static final DateTimeFormatter ISO_MILLIS =
            new DateTimeFormatterBuilder().appendInstant(3).toFormatter();
    private static final DateTimeFormatter LOCAL =
            DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss");
    private final List<String> fields;
    private final Map<String, String> types;
    private final ZoneId zone;
    private final boolean csv;
    final List<Map<String, Object>> records = new ArrayList<>();
    private int[] positions;

    // SDK order groups symbols first, keeping each symbol in chronological order.
    // Retain only the requested prefix while auditing the full selection.
    private final int limit;
    private final TreeMap<String,Deque<Map<String,Object>>> prefix = new TreeMap<>();
    private int retained;

    MarketPageOutput(MarketReadService.ReadRequest in, boolean csv, int limit) {
        this.limit = limit;
        fields = in.selected();
        types = in.fields();
        zone = ZoneId.of(in.timezone());
        this.csv = csv;
    }

    public void project(List<String> projection) {
        positions = fields.stream().mapToInt(projection::indexOf).toArray();
    }

    public void append(Group row) { append(row, null); }

    void append(Group row, String symbol) {
        if (limit > 0 && retained == limit && symbol.compareTo(prefix.lastKey()) >= 0) return;
        var record = new LinkedHashMap<String, Object>();
        for (int i = 0; i < positions.length; i++) {
            String name = fields.get(i);
            int column = positions[i];
            Object value =
                    row.getFieldRepetitionCount(column) == 0
                            ? null
                            : switch (types.get(name)) {
                                case "string" -> row.getString(column, 0);
                                case "date" ->
                                        LocalDate.ofEpochDay(row.getInteger(column, 0))
                                                + (csv || limit > 0 ? "" : "T00:00:00.000");
                                case "timestamp" -> timestamp(row.getLong(column, 0));
                                case "float64" -> {
                                    double x = row.getDouble(column, 0);
                                    yield Double.isFinite(x) ? x : null;
                                }
                                default ->
                                        throw new IllegalArgumentException(
                                                "Unknown market field type: " + name);
                            };
            record.put(name, value);
        }
        if (limit == 0) {
            records.add(record);
            return;
        }
        if (retained == limit) {
            var tail = prefix.lastEntry().getValue();
            tail.removeLast();
            if (tail.isEmpty()) prefix.pollLastEntry();
        } else retained++;
        prefix.computeIfAbsent(symbol, ignored -> new ArrayDeque<>()).addLast(record);
    }

    private String timestamp(long us) {
        var timestamp =
                Instant.ofEpochSecond(
                        Math.floorDiv(us, 1000000), Math.floorMod(us, 1000000) * 1000);
        if (limit == 0 && !csv) return ISO_MILLIS.format(timestamp);
        var local = timestamp.atZone(zone);
        String fraction =
                local.getNano() == 0
                        ? ""
                        : String.format(Locale.ROOT, ".%06d", local.getNano() / 1000);
        String offset = local.getOffset().getId();
        String formatted = LOCAL.format(local);
        return (limit > 0 ? formatted.replace(' ', 'T') : formatted) + fraction + (offset.equals("Z") ? "+00:00" : offset);
    }

    Map<String,String> dtypes() {
        var result = new LinkedHashMap<String,String>();
        for (String field : fields) result.put(field, switch (types.get(field)) {
            case "string" -> "str";
            case "date" -> "object";
            case "timestamp" -> "datetime64[us, " + zone + "]";
            default -> types.get(field);
        });
        return result;
    }

    public void finish() { prefix.values().forEach(records::addAll); }

    public void close() {}
}
