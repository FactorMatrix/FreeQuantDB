package org.freequantdb.modules.catalog.model;

import java.math.BigInteger;
import java.time.LocalDate;
import java.util.*;

/**
 * Shared physical row-range resolver for Catalog v6 archive-date mapping.
 *
 * <p>Resolution priority (no dataset-specific rules or hardcoded trading hours):
 * <ol>
 *   <li>Explicit {@code row_date_runs} physical run list.</li>
 *   <li>Explicit {@code row_date_order: "daily_rows"} declaration (rows physically
 *       contiguous in ascending ISO archive-date order matching positive {@code daily_rows}).</li>
 *   <li>Caller fallback: {@code time_column} (or legacy embedded row-group index).</li>
 *   <li>Caller fallback: single positive day in {@code daily_rows} for static snapshots.</li>
 * </ol>
 */
public final class ArchiveRowIndex {
    public static final String ROW_DATE_ORDER_KEY = "row_date_order";
    public static final String ROW_DATE_ORDER_DAILY_ROWS = "daily_rows";

    private ArchiveRowIndex() {}

    /** A contiguous 0-based physical row interval {@code [startRow, startRow + rowCount)}. */
    public record RowSpan(long startRow, long rowCount) {
        public long endRow() {
            return startRow + rowCount;
        }
    }

    /** A slice {@code [localStart, localStart + rowCount)} inside one Parquet RowGroup. */
    public record GroupSlice(int group, long localStart, long rowCount) {}

    public static boolean usesDailyRowsOrder(Map<String, ?> descriptor) {
        return descriptor != null
                && ROW_DATE_ORDER_DAILY_ROWS.equals(descriptor.get(ROW_DATE_ORDER_KEY));
    }

    public static boolean hasExplicitRowOrder(Map<String, ?> descriptor) {
        return descriptor != null
                && (descriptor.get("row_date_runs") != null || usesDailyRowsOrder(descriptor));
    }

    /**
     * Resolve archive-date physical row spans from {@code row_date_runs} (Priority 1) or
     * {@code row_date_order: "daily_rows"} (Priority 2). Returns {@code null} when neither
     * declaration is present so callers fall through to Priority 3/4.
     */
    public static NavigableMap<String, List<RowSpan>> resolveRowSpans(
            Map<String, ?> descriptor, long totalRows) {
        if (descriptor == null) return null;
        if (totalRows < 0) {
            throw new IllegalArgumentException("Total Parquet rows must be non-negative");
        }
        Object rawRuns = descriptor.get("row_date_runs");
        if (rawRuns != null) {
            return spansFromRuns(rawRuns, totalRows);
        }
        Object order = descriptor.get(ROW_DATE_ORDER_KEY);
        if (order != null) {
            if (!ROW_DATE_ORDER_DAILY_ROWS.equals(order)) {
                throw new IllegalArgumentException("Unsupported row_date_order: " + order);
            }
            Object rawDaily = descriptor.get("daily_rows");
            if (!(rawDaily instanceof Map<?, ?> dailyRows) || dailyRows.isEmpty()) {
                throw new IllegalArgumentException(
                        "row_date_order='daily_rows' requires a non-empty daily_rows map");
            }
            return spansFromDailyRows(dailyRows, totalRows);
        }
        return null;
    }

    /**
     * Return per-date physical row totals computed from {@code row_date_runs} or
     * {@code daily_rows} (Priority 1/2), or {@code null} if neither applies.
     */
    public static NavigableMap<String, Long> rowCounts(Map<String, ?> descriptor, long totalRows) {
        var spans = resolveRowSpans(descriptor, totalRows);
        if (spans == null) return null;
        var counts = new TreeMap<String, Long>();
        spans.forEach(
                (day, list) -> {
                    long sum = 0;
                    for (var span : list) sum += span.rowCount();
                    counts.put(day, sum);
                });
        return counts;
    }

    /**
     * Priority 4 helper: returns the single positive archive day if {@code daily_rows} contains
     * exactly one positive entry, or {@code null} otherwise.
     */
    public static String singlePositiveDay(Map<?, ?> dailyRows) {
        if (dailyRows == null || dailyRows.isEmpty()) return null;
        String found = null;
        for (var entry : dailyRows.entrySet()) {
            long count = nonNegativeCount(entry.getValue(), "daily_rows");
            if (count > 0) {
                if (found != null) return null;
                found = validIsoDate(entry.getKey(), "daily_rows");
            }
        }
        return found;
    }

    /**
     * Map the requested archive days' physical row spans onto Parquet RowGroup slices in
     * ascending physical order, skipping non-overlapping RowGroups completely.
     */
    public static List<GroupSlice> slicesForDays(
            NavigableMap<String, List<RowSpan>> spans,
            Set<String> wantedDays,
            List<Long> groupRowCounts) {
        if (spans == null || wantedDays == null || wantedDays.isEmpty() || groupRowCounts.isEmpty()) {
            return List.of();
        }
        var selected = new ArrayList<RowSpan>();
        for (var entry : spans.entrySet()) {
            if (wantedDays.contains(entry.getKey())) {
                selected.addAll(entry.getValue());
            }
        }
        if (selected.isEmpty()) return List.of();
        selected.sort(Comparator.comparingLong(RowSpan::startRow));
        var merged = new ArrayList<RowSpan>(selected.size());
        for (var span : selected) {
            if (span.rowCount() <= 0) continue;
            if (!merged.isEmpty() && merged.get(merged.size() - 1).endRow() == span.startRow()) {
                var prev = merged.remove(merged.size() - 1);
                merged.add(new RowSpan(prev.startRow(), prev.rowCount() + span.rowCount()));
            } else {
                merged.add(span);
            }
        }
        var slices = new ArrayList<GroupSlice>();
        int groupIndex = 0;
        long groupStart = 0;
        for (var span : merged) {
            long remainingStart = span.startRow();
            long remainingEnd = span.endRow();
            while (groupIndex < groupRowCounts.size() && remainingStart < remainingEnd) {
                long groupRows = groupRowCounts.get(groupIndex);
                long groupEnd = groupStart + groupRows;
                if (groupEnd <= remainingStart) {
                    groupStart = groupEnd;
                    groupIndex++;
                    continue;
                }
                if (groupStart >= remainingEnd) break;
                long overlapStart = Math.max(remainingStart, groupStart);
                long overlapEnd = Math.min(remainingEnd, groupEnd);
                if (overlapEnd > overlapStart) {
                    slices.add(
                            new GroupSlice(
                                    groupIndex, overlapStart - groupStart, overlapEnd - overlapStart));
                }
                if (groupEnd <= remainingEnd) {
                    groupStart = groupEnd;
                    groupIndex++;
                } else {
                    break;
                }
            }
        }
        return slices;
    }

    /**
     * When every date span maps cleanly to whole Parquet RowGroups (no RowGroup contains rows
     * from multiple dates), return the exact {@code date -> sorted group indices} map.
     * Returns {@code null} if any RowGroup spans more than one archive date.
     */
    public static NavigableMap<String, List<Integer>> alignedRowGroups(
            NavigableMap<String, List<RowSpan>> spans, List<Long> groupRowCounts) {
        if (spans == null) return null;
        var totalByGroup = new TreeMap<Integer, String>();
        var result = new TreeMap<String, List<Integer>>();
        var groupStarts = new long[groupRowCounts.size()];
        long offset = 0;
        for (int i = 0; i < groupRowCounts.size(); i++) {
            groupStarts[i] = offset;
            offset += groupRowCounts.get(i);
        }
        for (var entry : spans.entrySet()) {
            String day = entry.getKey();
            var dayGroups = new TreeSet<Integer>();
            for (var span : entry.getValue()) {
                if (span.rowCount() <= 0) continue;
                int g = Arrays.binarySearch(groupStarts, span.startRow());
                if (g < 0) return null; // span starts in the middle of a row group
                long cursor = span.startRow();
                long end = span.endRow();
                while (cursor < end) {
                    if (g >= groupRowCounts.size()) return null;
                    long count = groupRowCounts.get(g);
                    if (count == 0) {
                        g++;
                        continue;
                    }
                    if (cursor + count > end) return null; // span ends in the middle of a row group
                    String priorOwner = totalByGroup.putIfAbsent(g, day);
                    if (priorOwner != null && !priorOwner.equals(day)) return null;
                    dayGroups.add(g);
                    cursor += count;
                    g++;
                }
            }
            if (!dayGroups.isEmpty()) result.put(day, List.copyOf(dayGroups));
        }
        return result;
    }

    /**
     * Build a boolean array of length {@code localRowCount} marking which rows inside one
     * RowGroup belong to the provided slices for that group.
     */
    public static boolean[] groupMask(List<GroupSlice> groupSlices, int localRowCount) {
        var mask = new boolean[localRowCount];
        for (var slice : groupSlices) {
            int start = Math.toIntExact(slice.localStart());
            int end = Math.toIntExact(slice.localStart() + slice.rowCount());
            if (start < 0 || end > localRowCount) {
                throw new IllegalArgumentException("RowGroup slice exceeds physical group row count");
            }
            Arrays.fill(mask, start, end, true);
        }
        return mask;
    }

    private static NavigableMap<String, List<RowSpan>> spansFromRuns(Object rawRuns, long totalRows) {
        if (!(rawRuns instanceof List<?> list) || list.isEmpty()) {
            throw new IllegalArgumentException(
                    "row_date_runs must be a non-empty list of [date, positive_count] pairs");
        }
        var spans = new TreeMap<String, List<RowSpan>>();
        long cursor = 0;
        String prevDate = null;
        for (Object item : list) {
            if (!(item instanceof List<?> pair) || pair.size() != 2) {
                throw new IllegalArgumentException(
                        "Each row_date_runs entry must be a [date, count] pair");
            }
            String day = validIsoDate(pair.get(0), "row_date_runs");
            long count = positiveCount(pair.get(1), "row_date_runs");
            if (day.equals(prevDate)) {
                throw new IllegalArgumentException(
                        "row_date_runs must merge consecutive entries with the same date");
            }
            prevDate = day;
            spans.computeIfAbsent(day, ignored -> new ArrayList<>()).add(new RowSpan(cursor, count));
            cursor = Math.addExact(cursor, count);
        }
        if (cursor != totalRows) {
            throw new IllegalArgumentException(
                    "row_date_runs counts sum to " + cursor + " but Parquet has " + totalRows + " rows");
        }
        return spans;
    }

    private static NavigableMap<String, List<RowSpan>> spansFromDailyRows(
            Map<?, ?> dailyRows, long totalRows) {
        var sorted = new TreeMap<String, Long>();
        for (var entry : dailyRows.entrySet()) {
            String day = validIsoDate(entry.getKey(), "daily_rows");
            long count = nonNegativeCount(entry.getValue(), "daily_rows");
            if (count > 0) sorted.put(day, count);
        }
        if (sorted.isEmpty()) {
            throw new IllegalArgumentException(
                    "row_date_order='daily_rows' requires at least one positive daily_rows entry");
        }
        var spans = new TreeMap<String, List<RowSpan>>();
        long cursor = 0;
        for (var entry : sorted.entrySet()) {
            long count = entry.getValue();
            spans.put(entry.getKey(), List.of(new RowSpan(cursor, count)));
            cursor = Math.addExact(cursor, count);
        }
        if (cursor != totalRows) {
            throw new IllegalArgumentException(
                    "daily_rows counts sum to " + cursor + " but Parquet has " + totalRows + " rows");
        }
        return spans;
    }

    private static String validIsoDate(Object raw, String field) {
        LocalDate parsed = CatalogManifest.date(raw);
        if (parsed == null) {
            throw new IllegalArgumentException("Invalid ISO date in " + field + ": " + raw);
        }
        return parsed.toString();
    }

    private static long positiveCount(Object raw, String field) {
        long value = nonNegativeCount(raw, field);
        if (value <= 0) {
            throw new IllegalArgumentException(field + " count must be a positive integer");
        }
        return value;
    }

    private static long nonNegativeCount(Object raw, String field) {
        if (raw instanceof Integer || raw instanceof Long || raw instanceof Short || raw instanceof Byte) {
            long value = ((Number) raw).longValue();
            if (value < 0) throw new IllegalArgumentException(field + " count must be non-negative");
            return value;
        }
        if (raw instanceof BigInteger big) {
            if (big.signum() < 0) throw new IllegalArgumentException(field + " count must be non-negative");
            return big.longValueExact();
        }
        throw new IllegalArgumentException(field + " count must be an integer");
    }
}
