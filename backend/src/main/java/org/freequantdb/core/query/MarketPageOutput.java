package org.freequantdb.core.query;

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

    MarketPageOutput(MarketReadService.ReadRequest in, boolean csv) {
        fields = in.selected();
        types = in.fields();
        zone = ZoneId.of(in.timezone());
        this.csv = csv;
    }

    public void project(List<String> projection) {
        positions = fields.stream().mapToInt(projection::indexOf).toArray();
    }

    public void append(Group row) {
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
                                                + (csv ? "" : "T00:00:00.000");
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
        records.add(record);
    }

    private String timestamp(long us) {
        var timestamp =
                Instant.ofEpochSecond(
                        Math.floorDiv(us, 1000000), Math.floorMod(us, 1000000) * 1000);
        if (!csv) return ISO_MILLIS.format(timestamp);
        var local = timestamp.atZone(zone);
        String fraction =
                local.getNano() == 0
                        ? ""
                        : String.format(Locale.ROOT, ".%06d", local.getNano() / 1000);
        String offset = local.getOffset().getId();
        return LOCAL.format(local) + fraction + (offset.equals("Z") ? "+00:00" : offset);
    }

    public void finish() {}

    public void close() {}
}
