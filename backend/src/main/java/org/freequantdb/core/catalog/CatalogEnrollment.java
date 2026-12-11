package org.freequantdb.core.catalog;

import static org.freequantdb.core.catalog.CatalogPresentation.object;
import static org.freequantdb.core.catalog.CatalogPresentation.objects;

import org.freequantdb.core.management.ManagementDomain;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.*;

/** Combine published calendars with subscription history and locally verified evidence. */
@Service
public final class CatalogEnrollment implements ManagementDomain {
    @Override
    public Set<String> operations() {
        return Set.of(
                "catalog.scope_candidates",
                "catalog.empty_status",
                "catalog.item",
                "catalog.preview",
                "catalog.enroll_changes",
                "catalog.enroll_proof",
                "catalog.uncovered",
                "catalog.resume",
                "catalog.force",
                "catalog.queueable");
    }

    @Override
    public Object handle(String op, Map<String, Object> a) {
        return switch (op) {
            case "catalog.scope_candidates" -> scoped(a);
            case "catalog.empty_status" -> empty(a);
            case "catalog.item" -> item(a);
            case "catalog.preview" -> preview(a);
            case "catalog.enroll_changes" -> changes(a);
            case "catalog.enroll_proof" -> proof(a);
            case "catalog.uncovered" -> uncovered(a);
            case "catalog.resume" -> resume(a);
            case "catalog.force" ->
                    List.of("complete", "failed", "cancelled")
                                    .contains(a.getOrDefault("status", ""))
                            || "paused".equals(a.get("status"))
                                    && Boolean.TRUE.equals(a.get("resume"));
            case "catalog.queueable" -> !Set.of("ready", "no_magnet").contains(a.get("action"));
            default -> throw new IllegalArgumentException("Unknown catalog enrollment operation");
        };
    }

    private static String bound(Map<String, Object> a, String key, String fallback) {
        return a.get(key) instanceof String text ? text : fallback;
    }

    private static boolean within(String value, String start, String end) {
        return value.compareTo(start) >= 0 && value.compareTo(end) <= 0;
    }

    private static Set<String> positive(Map<String, Object> row, String start, String end) {
        var dates = new TreeSet<String>();
        object(row, "daily_rows")
                .forEach(
                        (d, n) -> {
                            if (((Number) n).doubleValue() > 0 && within(d, start, end))
                                dates.add(d);
                        });
        return dates;
    }

    private static Object scoped(Map<String, Object> a) {
        var provided = object(a, "provided");
        String first = bound(a, "first", "0001-01-01"), last = bound(a, "last", "9999-12-31");
        var states = new TreeMap<String, Object>();
        object(a, "states")
                .forEach(
                        (d, s) -> {
                            if (within(d, first, last)) states.put(d, s);
                        });
        String start = CatalogPresentation.max(first, bound(provided, "start_date", first));
        String end =
                last.compareTo(bound(provided, "end_date", last)) <= 0
                        ? last
                        : (String) provided.get("end_date");
        var packages = objects(a, "packages");
        CatalogSelection.days(start, end, packages)
                .forEach(
                        (day, e) -> {
                            if (((Number) e.get(1)).doubleValue() > 0) states.remove(day);
                            else states.put(day, "empty");
                        });
        var positions = new ArrayList<Integer>();
        for (int i = 0; i < packages.size(); i++) {
            if (!states.keySet().containsAll(positive(packages.get(i), start, end)))
                positions.add(i);
        }
        return Map.of("states", states, "positions", positions);
    }

    private static String empty(Map<String, Object> args) {
        if (args.get("first") instanceof String first
                && args.get("last") instanceof String last
                && ((Number) args.get("state_count")).longValue()
                        == 1
                                + ChronoUnit.DAYS.between(
                                        LocalDate.parse(first), LocalDate.parse(last)))
            return "empty";
        return "no_data";
    }

    private static String item(Map<String, Object> p) {
        if (!"available".equals(p.get("magnet_status"))) return "no_magnet";
        if ("current".equals(p.get("version_status"))) return "ready";
        if ("new_version".equals(p.get("version_status"))) return "revision";
        return "verify_or_download";
    }

    private static Object preview(Map<String, Object> a) {
        var results = new LinkedHashMap<String, Object>();
        var items = objects(a, "items");
        boolean fallback = Boolean.TRUE.equals(a.get("fallback"));
        long bytes =
                items.stream()
                        .filter(
                                i ->
                                        Set.of("verify_or_download", "revision")
                                                .contains(i.get("action")))
                        .mapToLong(i -> ((Number) i.get("size")).longValue())
                        .sum();
        results.put("bytes", bytes);
        results.put("catalog_empty", items.isEmpty());
        results.put(
                "calendar",
                Boolean.TRUE.equals(a.get("calendar")) ? "known_within_declared_range" : "pending");
        results.put("available_granularities", new TreeSet<>((List<?>) a.get("kinds")));
        results.put("fallback_required", fallback);
        results.put(
                "daily_fallback_selected",
                fallback && Boolean.TRUE.equals(a.get("allow_fallback")));
        results.put("fallback_reason", fallback ? "Requested package kind unavailable" : null);
        if (((List<?>) a.get("kinds")).isEmpty()) results.put("publication_status", empty(a));
        return results;
    }

    private static Object changes(Map<String, Object> a) {
        var packages = objects(a, "packages");
        var selected = objects(a, "selected");
        var observed = new LinkedHashMap<String, Object>();
        for (var p : packages) observed.put((String) p.get("path"), p.get("info_hash"));
        if (observed.equals(a.get("previous"))) return Map.of("unchanged", true);
        var positions = new ArrayList<Integer>();
        boolean bounded = a.get("first") != null || a.get("last") != null;
        var added = new HashSet<>((List<?>) a.get("added"));
        var changed = new HashSet<Object>(added);
        changed.addAll((List<?>) a.get("updated"));
        var previous = object(a, "previous");
        boolean fresh =
                a.get("previous") == null
                        && !observed.isEmpty()
                        && added.containsAll(observed.keySet());
        String latest =
                selected.stream()
                        .map(p -> (String) p.get("end_date"))
                        .max(String::compareTo)
                        .orElse("");
        for (int i = 0; i < selected.size(); i++) {
            var p = selected.get(i);
            Object path = p.get("path"), id = p.get("info_hash");
            if (bounded
                    || (a.get("previous") != null
                            ? !Objects.equals(id, previous.get(path))
                            : fresh ? latest.equals(p.get("end_date")) : changed.contains(path)))
                positions.add(i);
        }
        return Map.of("positions", positions, "observed", observed, "unchanged", false);
    }

    private static Object proof(Map<String, Object> a) {
        var packages = objects(a, "packages");
        var ready = new HashSet<>((List<?>) a.get("ready"));
        var local = object(a, "local");
        var prev = object(a, "previous");
        var daysByPosition = new TreeMap<String, Object>();
        var wanted = new TreeSet<String>();
        var scheduled = new ArrayList<Integer>();
        for (int i = 0; i < packages.size(); i++) {
            var p = packages.get(i);
            var id = p.get("info_hash");
            if (ready.contains(id)) continue;
            if (!Boolean.TRUE.equals(a.get("market"))
                    || Boolean.TRUE.equals(p.get("rollup"))
                    || !Objects.equals(id, local.getOrDefault(p.get("file"), id))
                    || !Objects.equals(id, prev.getOrDefault(p.get("path"), id))) scheduled.add(i);
            else {
                var dates =
                        positive(
                                p, bound(a, "first", "0001-01-01"), bound(a, "last", "9999-12-31"));
                daysByPosition.put(Integer.toString(i), dates);
                wanted.addAll(dates);
            }
        }
        return Map.of("scheduled", scheduled, "days", daysByPosition, "wanted", wanted);
    }

    private static Object uncovered(Map<String, Object> a) {
        var selected = new TreeSet<>((List<Integer>) a.get("scheduled"));
        var covered = new HashSet<>((List<?>) a.get("covered"));
        object(a, "days")
                .forEach(
                        (i, days) -> {
                            if (!covered.containsAll((Collection<?>) days))
                                selected.add(Integer.parseInt(i));
                        });
        return selected;
    }

    private static Object resume(Map<String, Object> a) {
        String first = bound(a, "first", "0001-01-01"), last = bound(a, "last", "9999-12-31");
        var expected = a.get("expected");
        boolean allow = Boolean.TRUE.equals(a.get("allow_fallback"));
        return objects(a, "tasks").stream()
                .filter(
                        t ->
                                ((String) t.get("end_date")).compareTo(first) >= 0
                                        && ((String) t.get("start_date")).compareTo(last) <= 0
                                        && ("auto".equals(expected)
                                                || Objects.equals(t.get("period_kind"), expected)
                                                || allow && "day".equals(t.get("period_kind"))))
                .map(t -> t.get("id"))
                .toList();
    }
}
