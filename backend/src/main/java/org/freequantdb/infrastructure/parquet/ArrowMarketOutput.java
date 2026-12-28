package org.freequantdb.infrastructure.parquet;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.parquet.example.data.Group;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;

/** Writes only projected query results, with the exact timezone and nullable types. */
public final class ArrowMarketOutput implements MarketOutput {
    private static final int BATCH_ROWS = 8192;
    private final RootAllocator allocator = new RootAllocator();
    private final VectorSchemaRoot root;
    private final ArrowStreamWriter writer;
    private final List<String> columns;
    private List<String> scanColumns;
    private int[] positions;
    private int rows;

    public ArrowMarketOutput(Path path, List<String> columns, Map<String, String> types, String timezone) throws IOException {
        this.columns = columns;
        root = VectorSchemaRoot.create(new Schema(
                columns.stream().map(c -> field(c, types.get(c), timezone)).toList()), allocator);
        try {
            writer = new ArrowStreamWriter(root, null, new java.io.BufferedOutputStream(Files.newOutputStream(path, StandardOpenOption.CREATE_NEW), 65536));
        } catch (IOException | RuntimeException error) {
            root.close();
            allocator.close();
            throw error;
        }
    }

    public static List<Field> fields(Map<String, String> types, String timezone) {
        return types.entrySet().stream().map(f -> field(f.getKey(), f.getValue(), timezone)).toList();
    }

    private static Field field(String name, String type, String timezone) {
        return Field.nullable(name, switch (type) {
            case "string" -> ArrowType.Utf8.INSTANCE;
            case "date" -> new ArrowType.Date(DateUnit.DAY);
            case "timestamp" -> new ArrowType.Timestamp(TimeUnit.MICROSECOND, timezone);
            case "float64" -> new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
            default -> throw new IllegalArgumentException("Unsupported market field type: " + type);
        });
    }

    public void project(List<String> projection) {
        if (!projection.equals(scanColumns)) {
            scanColumns = projection;
            positions = columns.stream().mapToInt(projection::indexOf).toArray();
        }
    }

    public void append(Group row) throws IOException {
        if (rows == BATCH_ROWS) flush();
        var vectors = root.getFieldVectors();
        for (int i = 0; i < positions.length; i++) {
            int column = positions[i];
            var vector = vectors.get(i);
            if (row.getFieldRepetitionCount(column) == 0) {
                vector.setNull(rows);
                continue;
            }
            if (vector instanceof VarCharVector text) text.setSafe(rows, row.getBinary(column, 0).getBytes());
            else if (vector instanceof DateDayVector dates) dates.setSafe(rows, row.getInteger(column, 0));
            else if (vector instanceof TimeStampMicroTZVector times) times.setSafe(rows, row.getLong(column, 0));
            else ((Float8Vector) vector).setSafe(rows, row.getDouble(column, 0));
        }
        rows++;
    }

    private void flush() throws IOException {
        if (rows == 0) return;
        root.setRowCount(rows);
        writer.writeBatch();
        root.getFieldVectors().forEach(vector -> vector.reset());
        rows = 0;
    }

    public void finish() throws IOException {
        flush();
        writer.end();
    }

    @Override
    public void close() throws IOException {
        try (allocator; root; writer) {
            // Close in stream, vector, allocator order.
        }
    }
}
