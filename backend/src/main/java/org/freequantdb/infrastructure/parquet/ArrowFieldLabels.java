package org.freequantdb.infrastructure.parquet;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;

import java.util.Locale;
import java.util.stream.Collectors;

/** Public physical type labels used by the workbench for independently authored descriptors. */
public final class ArrowFieldLabels {
    public static String label(Field field) {
        var type = field.getType();
        if (type instanceof ArrowType.Int n)
            return (n.getIsSigned() ? "int" : "uint") + n.getBitWidth();
        if (type instanceof ArrowType.Decimal n)
            return "decimal" + n.getBitWidth() + "(" + n.getPrecision() + ", " + n.getScale() + ")";
        if (type instanceof ArrowType.FloatingPoint n)
            return switch (n.getPrecision()) {
                case HALF -> "halffloat";
                case SINGLE -> "float";
                case DOUBLE -> "double";
            };
        if (type instanceof ArrowType.Timestamp stamp)
            return "timestamp["
                    + unit(stamp.getUnit().name())
                    + (stamp.getTimezone() == null ? "" : ", tz=" + stamp.getTimezone())
                    + "]";
        if (type instanceof ArrowType.Date day)
            return day.getUnit().name().equals("DAY") ? "date32[day]" : "date64[ms]";
        if (type instanceof ArrowType.Duration duration)
            return "duration[" + unit(duration.getUnit().name()) + "]";
        if (type instanceof ArrowType.Time time)
            return "time" + time.getBitWidth() + "[" + unit(time.getUnit().name()) + "]";
        if (type instanceof ArrowType.FixedSizeBinary bytes)
            return "fixed_size_binary[" + bytes.getByteWidth() + "]";
        if (type instanceof ArrowType.FixedSizeList list)
            return "fixed_size_list<" + children(field) + ">[" + list.getListSize() + "]";
        if (type instanceof ArrowType.Map map) {
            var items = field.getChildren().get(0).getChildren();
            return "map<"
                    + label(items.get(0))
                    + ", "
                    + label(items.get(1))
                    + (map.getKeysSorted() ? ", keys_sorted" : "")
                    + ">";
        }
        return switch (type.getTypeID()) {
            case Utf8 -> "string";
            case LargeUtf8 -> "large_string";
            case Bool -> "bool";
            case List -> "list<" + children(field) + ">";
            case LargeList -> "large_list<" + children(field) + ">";
            case Struct -> "struct<" + children(field) + ">";
            case LargeBinary -> "large_binary";
            case Utf8View -> "string_view";
            case BinaryView -> "binary_view";
            default -> type.getTypeID().name().toLowerCase(Locale.ROOT);
        };
    }

    private static String children(Field field) {
        return field.getChildren().stream()
                .map(f -> f.getName() + ": " + label(f) + (f.isNullable() ? "" : " not null"))
                .collect(Collectors.joining(", "));
    }

    private static String unit(String value) {
        return switch (value) {
            case "SECOND" -> "s";
            case "MILLISECOND" -> "ms";
            case "MICROSECOND" -> "us";
            case "NANOSECOND" -> "ns";
            default -> throw new IllegalArgumentException("Invalid time unit: " + value);
        };
    }
}
