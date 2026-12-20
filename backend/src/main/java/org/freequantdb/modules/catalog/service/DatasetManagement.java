package org.freequantdb.modules.catalog.service;

import java.util.*;
import org.springframework.stereotype.Service;

/** Plan archive selection from published dates. Only the native owner can enqueue or install files. */
@Service
public final class DatasetManagement {
    private static final List<String> KINDS = List.of("year", "month", "day");

    private record Package(int position, String kind, String path, String start, String end,
                           boolean available, Map<String, Number> daily) {}

    public record Periods(List<Integer> positions, String expected, boolean fallback) {}

    public String enqueue(String publication, boolean fallbackRequired, List<Map<String,Object>> items,
                          String emptyStatus) {
        if (publication != null) return publication;
        if (fallbackRequired) return "fallback_required";
        boolean unavailable = false;
        for (var item : items) {
            var action = item.get("action");
            if (!"ready".equals(action) && !"no_magnet".equals(action)) return "enqueue";
            if ("no_magnet".equals(action) && !"available".equals(item.get("local"))) unavailable = true;
        }
        if (items.isEmpty()) return emptyStatus;
        return unavailable ? "no_magnet" : "complete";
    }

    @SuppressWarnings("unchecked")
    public Periods select(Map<String,Object> args, ScopeBounds.Bounds bounds, List<Map<String,Object>> rows) {
        String granularity = (String) args.get("granularity");
        Object fallbackValue = args.getOrDefault("allow_daily_fallback", false);
        if (!(fallbackValue instanceof Boolean allowFallback)) throw invalidOptions();
        String expected = granularity;
        if (expected == null || expected.isEmpty()) {
            expected = allowFallback ? (args.get("month") != null ? "month" : args.get("year") != null ? "year" : "day") : "auto";
        }
        if (!expected.equals("auto") && !KINDS.contains(expected)) throw invalidOptions();
        List<Package> candidates = new ArrayList<>();
        for (var row : rows) {
            candidates.add(new Package(candidates.size(), (String) row.get("period_kind"), (String) row.get("path"),
                    (String) row.get("start_date"), (String) row.get("end_date"),
                    "available".equals(row.get("local_status")) || "available".equals(row.get("magnet_status")),
                    (Map<String, Number>) row.get("daily_rows")));
        }
        String kind = expected;
        boolean fallback = ("month".equals(kind) || "year".equals(kind)) && candidates.stream().noneMatch(p -> kind.equals(p.kind()));
        String selectedKind = fallback && allowFallback ? "day" : kind;
        candidates.removeIf(p -> !selectedKind.equals("auto") && !selectedKind.equals(p.kind()));
        candidates.sort(Comparator.comparing((Package p) -> !p.available())
                .thenComparingInt(p -> KINDS.indexOf(p.kind())).thenComparing(Package::path));
        String first = bounds.first();
        String last = bounds.last();
        Set<String> covered = new HashSet<>();
        List<Package> selected = new ArrayList<>();
        for (var candidate : candidates) {
            boolean needed = false;
            for (var entry : candidate.daily().entrySet()) {
                String day = entry.getKey();
                if (entry.getValue().longValue() > 0 && (first == null || day.compareTo(first) >= 0)
                        && (last == null || day.compareTo(last) <= 0) && covered.add(day)) {
                    needed = true;
                }
            }
            if (needed) selected.add(candidate);
        }
        selected.sort(Comparator.comparing(Package::start).thenComparing(Package::end));
        return new Periods(selected.stream().map(Package::position).toList(),expected,fallback);
    }

    private static IllegalArgumentException invalidOptions() {
        return new IllegalArgumentException("Invalid download granularity or daily fallback option");
    }
}
