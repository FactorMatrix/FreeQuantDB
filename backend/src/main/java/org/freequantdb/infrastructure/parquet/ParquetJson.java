package org.freequantdb.infrastructure.parquet;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.Type;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteOrder;
import java.time.Instant;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

/** Convert projected Parquet values to the JSON types the workbench can represent exactly. */
public final class ParquetJson {
    private static final BigInteger JSON_INT_LIMIT = BigInteger.ONE.shiftLeft(53);
    private static final DateTimeFormatter SECONDS = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss");
    private static final DateTimeFormatter CLOCK = DateTimeFormatter.ofPattern("HH:mm:ss");

    public static Object get(Group row, int column, Type type, Field arrow) {
        int count = row.getFieldRepetitionCount(column);
        if (type.isRepetition(Type.Repetition.REPEATED)) {
            var entries = new ArrayList<Object>(count);
            for (int i = 0; i < count; i++) entries.add(value(row, column, i, type, arrow));
            return entries;
        }
        return count == 0 ? null : value(row, column, 0, type, arrow);
    }

    private static Object value(Group row, int column, int index, Type type, Field arrow) {
        if (!type.isPrimitive()) return compound(row.getGroup(column, index), type.asGroupType(), arrow);
        var primitive = type.asPrimitiveType().getPrimitiveTypeName();
        var logical = type.getLogicalTypeAnnotation();
        if (arrow != null && arrow.getType() instanceof ArrowType.Null) return null;
        if (arrow != null && arrow.getType() instanceof ArrowType.Duration duration)
            return duration(row.getLong(column, index), duration.getUnit());
        if (logical instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation)
            return LocalDate.ofEpochDay(row.getInteger(column, index)).toString();
        if (logical instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation stamp) {
            var instant = instant(row.getLong(column, index), stamp.getUnit());
            ZoneId zone = zone(arrow, stamp);
            return stamp(instant, zone);
        }
        if (logical instanceof LogicalTypeAnnotation.TimeLogicalTypeAnnotation clock) {
            long ticks = clock.getUnit() == LogicalTypeAnnotation.TimeUnit.MILLIS
                    ? row.getInteger(column, index) : row.getLong(column, index);
            LocalTime local = LocalTime.ofNanoOfDay(Math.multiplyExact(ticks, nanosPerTick(clock.getUnit())));
            return CLOCK.format(local) + fraction(local.getNano() / 1000 * 1000);
        }
        if (logical instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation decimal) {
            BigInteger raw = switch (primitive) {
                case INT32 -> BigInteger.valueOf(row.getInteger(column, index));
                case INT64 -> BigInteger.valueOf(row.getLong(column, index));
                case BINARY, FIXED_LEN_BYTE_ARRAY -> new BigInteger(row.getBinary(column, index).getBytes());
                default -> throw new IllegalArgumentException("Invalid Parquet decimal type");
            };
            return new BigDecimal(raw, decimal.getScale()).toString();
        }
        if (logical instanceof LogicalTypeAnnotation.IntLogicalTypeAnnotation integer && !integer.isSigned()) {
            BigInteger raw = primitive == org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32
                    ? BigInteger.valueOf(Integer.toUnsignedLong(row.getInteger(column, index)))
                    : new BigInteger(Long.toUnsignedString(row.getLong(column, index)));
            return jsonInteger(raw);
        }
        if (logical instanceof LogicalTypeAnnotation.StringLogicalTypeAnnotation
                || logical instanceof LogicalTypeAnnotation.JsonLogicalTypeAnnotation
                || logical instanceof LogicalTypeAnnotation.EnumLogicalTypeAnnotation)
            return row.getString(column, index);
        if (logical instanceof LogicalTypeAnnotation.UUIDLogicalTypeAnnotation) {
            var bytes = row.getBinary(column, index).toByteBuffer().order(ByteOrder.BIG_ENDIAN);
            return new UUID(bytes.getLong(), bytes.getLong()).toString();
        }
        if (logical instanceof LogicalTypeAnnotation.Float16LogicalTypeAnnotation) {
            short half = row.getBinary(column, index).toByteBuffer().order(ByteOrder.LITTLE_ENDIAN).getShort();
            int exponent = (half >>> 10) & 31, mantissa = half & 1023;
            if (exponent == 31) return null;
            double value = exponent == 0 ? Math.scalb(mantissa, -24) : Math.scalb(mantissa + 1024, exponent - 25);
            return half < 0 ? -value : value;
        }
        return switch (primitive) {
            case BOOLEAN -> row.getBoolean(column, index);
            case INT32 -> row.getInteger(column, index);
            case INT64 -> jsonInteger(BigInteger.valueOf(row.getLong(column, index)));
            case INT96 -> {
                var binary = row.getInt96(column, index).toByteBuffer().order(ByteOrder.LITTLE_ENDIAN);
                long nanos = binary.getLong(), julian = binary.getInt();
                yield stamp(Instant.ofEpochSecond(Math.multiplyExact(julian - 2_440_588, 86_400), nanos), null);
            }
            case FLOAT -> {
                float number = row.getFloat(column, index);
                yield Float.isFinite(number) ? (double) number : null;
            }
            case DOUBLE -> {
                double number = row.getDouble(column, index);
                yield Double.isFinite(number) ? number : null;
            }
            case BINARY, FIXED_LEN_BYTE_ARRAY ->
                    "base64:" + Base64.getEncoder().encodeToString(row.getBinary(column, index).getBytes());
        };
    }

    private static Object compound(Group row, GroupType type, Field arrow) {
        var logical = type.getLogicalTypeAnnotation();
        if (logical instanceof LogicalTypeAnnotation.ListLogicalTypeAnnotation) {
            Type repeated = type.getType(0);
            Field element = child(arrow, 0);
            var result = new ArrayList<>();
            for (int i = 0; i < row.getFieldRepetitionCount(0); i++) {
                if (!repeated.isPrimitive() && repeated.asGroupType().getFieldCount() == 1
                        && !repeated.getName().equals("array") && !repeated.getName().equals(type.getName() + "_tuple")) {
                    result.add(get(row.getGroup(0, i), 0, repeated.asGroupType().getType(0), element));
                } else {
                    result.add(value(row, 0, i, repeated, element));
                }
            }
            return result;
        }
        if (logical instanceof LogicalTypeAnnotation.MapLogicalTypeAnnotation) {
            var pair = type.getType(0).asGroupType();
            Field entry = child(arrow, 0);
            var result = new ArrayList<>();
            for (int i = 0; i < row.getFieldRepetitionCount(0); i++) {
                Group mapEntry = row.getGroup(0, i);
                var tuple = new ArrayList<>(2);
                tuple.add(get(mapEntry, 0, pair.getType(0), child(entry, 0)));
                tuple.add(get(mapEntry, 1, pair.getType(1), child(entry, 1)));
                result.add(tuple);
            }
            return result;
        }
        var result = new LinkedHashMap<String, Object>();
        for (int i = 0; i < type.getFieldCount(); i++) {
            Type member = type.getType(i);
            result.put(member.getName(), get(row, i, member, child(arrow, i)));
        }
        return result;
    }

    public static boolean timestamp(Type type) {
        return type.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation;
    }

    static boolean date(Type type) {
        return type.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation;
    }

    public static ZoneId zone(Field arrow, LogicalTypeAnnotation.TimestampLogicalTypeAnnotation time) {
        if (arrow != null && arrow.getType() instanceof ArrowType.Timestamp stamp)
            return stamp.getTimezone() == null ? null : ZoneId.of(stamp.getTimezone());
        return time.isAdjustedToUTC() ? ZoneOffset.UTC : null;
    }

    public static Instant instant(long time, LogicalTypeAnnotation.TimeUnit unit) {
        long perSecond = 1_000_000_000 / nanosPerTick(unit);
        return Instant.ofEpochSecond(Math.floorDiv(time, perSecond), Math.floorMod(time, perSecond) * nanosPerTick(unit));
    }

    static long nanosPerTick(LogicalTypeAnnotation.TimeUnit unit) {
        return switch (unit) {
            case MILLIS -> 1_000_000;
            case MICROS -> 1_000;
            case NANOS -> 1;
        };
    }

    private static String stamp(Instant value, ZoneId zone) {
        if (zone == null) {
            return SECONDS.format(LocalDateTime.ofInstant(value, ZoneOffset.UTC)) + fraction(value.getNano());
        }
        OffsetDateTime date = value.atZone(zone).toOffsetDateTime();
        String offset = date.getOffset().equals(ZoneOffset.UTC) ? "+00:00" : date.getOffset().toString();
        return SECONDS.format(date) + fraction(value.getNano()) + offset;
    }

    private static String fraction(int nanos) {
        if (nanos == 0) return "";
        return nanos % 1000 == 0 ? String.format(Locale.ROOT, ".%06d", nanos / 1000)
                : String.format(Locale.ROOT, ".%09d", nanos);
    }

    private static String duration(long raw, org.apache.arrow.vector.types.TimeUnit unit) {
        var value = switch (unit) {
            case SECOND -> Duration.ofSeconds(raw);
            case MILLISECOND -> Duration.ofMillis(raw);
            case MICROSECOND -> Duration.ofSeconds(Math.floorDiv(raw, 1_000_000), Math.floorMod(raw, 1_000_000) * 1000L);
            case NANOSECOND -> Duration.ofNanos(raw);
        };
        long days = Math.floorDiv(value.getSeconds(), 86_400);
        String clock = CLOCK.format(LocalTime.ofSecondOfDay(Math.floorMod(value.getSeconds(), 86_400)))
                + fraction(value.getNano());
        if (unit == org.apache.arrow.vector.types.TimeUnit.NANOSECOND)
            return days + " days " + (days < 0 ? "+" : "") + clock;
        if (days == 0) return clock.charAt(0) == '0' ? clock.substring(1) : clock;
        return days + (Math.abs(days) == 1 ? " day, " : " days, ")
                + (clock.charAt(0) == '0' ? clock.substring(1) : clock);
    }

    private static Field child(Field field, int index) {
        return field == null || index >= field.getChildren().size() ? null : field.getChildren().get(index);
    }

    private static Object jsonInteger(BigInteger n) {
        return n.abs().compareTo(JSON_INT_LIMIT) < 0 ? n.longValueExact() : n.toString();
    }
}
