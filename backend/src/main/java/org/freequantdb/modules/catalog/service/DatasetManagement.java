package org.freequantdb.modules.catalog.service;

import org.freequantdb.interfaces.sdk.ManagementDomain;

import java.util.*;
import org.springframework.stereotype.Service;

/** Plan archive selection from published dates. Only the native owner can enqueue or install files. */
@Service
public final class DatasetManagement implements ManagementDomain {
    private static final List<String> KINDS = List.of("year", "month", "day");

    @Override
    public Set<String> operations() {
        return Set.of("dataset.plan", "dataset.source", "dataset.enqueue");
    }

    private record Package(int position, String kind, String path, String start, String end,
                           boolean available, Map<String, Number> daily) {}

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "dataset.plan" -> select(args);
            case "dataset.source" -> sources(args);
            case "dataset.enqueue" -> enqueue(args);
            default -> throw new IllegalArgumentException("Unknown dataset operation");
        };
    }

    @SuppressWarnings("unchecked")
    private static List<String> sources(Map<String, Object> args) {
        var sources = new ArrayList<>((List<String>) args.get("sources"));
        var source = (String) args.get("source");
        if ("remove".equals(args.get("action"))) {
            sources.removeIf(source::equals);
            return sources;
        }
        if ("activate".equals(args.get("action"))) {
            sources.removeIf(source::equals);
            sources.add(0, source);
            return sources;
        }
        var previous = (String) args.get("previous");
        var roots = (List<String>) args.get("roots");
        int duplicate = roots.indexOf(args.get("root"));
        int position;
        if (previous != null) {
            position = sources.indexOf(previous);
            if (position < 0) throw new IllegalArgumentException("The catalog source no longer exists");
            if (duplicate >= 0 && duplicate != position) throw new IllegalArgumentException("The catalog source already exists");
            sources.set(position, source);
        } else if (duplicate >= 0) {
            position = duplicate;
        } else {
            position = sources.size();
            sources.add(source);
        }
        if (Boolean.TRUE.equals(args.get("make_default"))) sources.add(0, sources.remove(position));
        return sources;
    }

    @SuppressWarnings("unchecked")
    private static Object enqueue(Map<String, Object> args) {
        var declared = args.get("publication_status");
        if (declared != null) return declared;
        if (Boolean.TRUE.equals(args.get("fallback_required")) && !Boolean.TRUE.equals(args.get("daily_fallback_selected"))
                && Boolean.TRUE.equals(args.get("has_granularities"))) return "fallback_required";
        var items = (List<Map<String, String>>) args.get("items");
        boolean unavailable = false;
        for (var item : items) {
            String action = item.get("action");
            if (!"ready".equals(action) && !"no_magnet".equals(action)) return "enqueue";
            if ("no_magnet".equals(action) && !"available".equals(item.get("local"))) unavailable = true;
        }
        if (items.isEmpty()) return args.get("empty_status");
        return unavailable ? "no_magnet" : "complete";
    }

    @SuppressWarnings("unchecked")
    private static Object select(Map<String, Object> args) {
        String granularity = (String) args.get("granularity");
        Object fallbackValue = args.getOrDefault("allow_daily_fallback", false);
        if (!(fallbackValue instanceof Boolean allowFallback)) throw invalidOptions();
        String expected = granularity;
        if (expected == null || expected.isEmpty()) {
            expected = allowFallback ? (args.get("month") != null ? "month" : args.get("year") != null ? "year" : "day") : "auto";
        }
        if (!expected.equals("auto") && !KINDS.contains(expected)) throw invalidOptions();
        List<Package> candidates = new ArrayList<>();
        var rows = (List<Map<String, Object>>) args.get("packages");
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
        String first = (String) args.get("start");
        String last = (String) args.get("end");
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
        return Map.of("positions", selected.stream().map(Package::position).toList(),
                      "expected", expected, "fallback", fallback);
    }

    private static IllegalArgumentException invalidOptions() {
        return new IllegalArgumentException("Invalid download granularity or daily fallback option");
    }
}
