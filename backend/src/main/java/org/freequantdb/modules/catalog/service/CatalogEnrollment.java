package org.freequantdb.modules.catalog.service;

import static org.freequantdb.modules.catalog.service.CatalogPresentation.object;

import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.*;

/** Combine published calendars with subscription history and locally verified evidence. */
@Service
public final class CatalogEnrollment {

    public record Candidates(Map<String,Object> states, List<Integer> positions) {}
    public record Changes(Map<String,String> observed, List<Integer> positions) {}
    public record Proof(List<Integer> scheduled, Map<Integer,Set<String>> days, NavigableSet<String> wanted) {
        public Set<Integer> uncovered(Set<String> covered) {
            var result = new TreeSet<>(scheduled);
            days.forEach((i,dates) -> {
                if (!covered.containsAll(dates)) result.add(i);
            });
            return result;
        }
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

    public Candidates scopeCandidates(ScopeBounds.Bounds bounds, Map<String,Object> index,
                                      List<Map<String,Object>> packages) {
        var provided = object(index, "provided_range");
        String first = Objects.requireNonNullElse(bounds.first(), "0001-01-01");
        String last = Objects.requireNonNullElse(bounds.last(), "9999-12-31");
        var states = new TreeMap<String, Object>();
        object(index, "period_states")
                .forEach(
                        (d, s) -> {
                            if (within(d, first, last)) states.put(d, s);
                        });
        String start = CatalogPresentation.max(first, bound(provided, "start_date", first));
        String end =
                last.compareTo(bound(provided, "end_date", last)) <= 0
                        ? last
                        : (String) provided.get("end_date");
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
        return new Candidates(states, positions);
    }

    public String emptyStatus(String first, String last, int count) {
        if (first != null && last != null
                && count == 1 + ChronoUnit.DAYS.between(LocalDate.parse(first),LocalDate.parse(last)))
            return "empty";
        return "no_data";
    }

    public String catalogItem(Map<String, Object> p) {
        if (!"available".equals(p.get("magnet_status"))) return "no_magnet";
        if ("current".equals(p.get("version_status"))) return "ready";
        if ("new_version".equals(p.get("version_status"))) return "revision";
        return "verify_or_download";
    }

    public Map<String,Object> preview(ScopeBounds.Bounds bounds, int states, boolean calendar, Set<String> kinds,
                                      boolean fallback, boolean allowFallback, List<Map<String,Object>> items) {
        var results = new LinkedHashMap<String,Object>();
        long bytes = 0;
        for (var item : items) {
            if (Set.of("verify_or_download","revision").contains(item.get("action"))
                    && item.get("entry") instanceof Map<?,?> entry)
                bytes += ((Number)entry.get("size")).longValue();
        }
        results.put("bytes", bytes);
        results.put("catalog_empty", items.isEmpty());
        results.put("calendar", calendar ? "known_within_declared_range" : "pending");
        results.put("available_granularities", new TreeSet<>(kinds));
        results.put("fallback_required", fallback);
        results.put("daily_fallback_selected", fallback && allowFallback);
        results.put("fallback_reason", fallback ? "Requested package kind unavailable" : null);
        if (kinds.isEmpty()) results.put("publication_status", emptyStatus(bounds.first(),bounds.last(),states));
        return results;
    }

    /** A null observation means that the previous subscription snapshot remains authoritative. */
    public Changes changes(ScopeBounds.Bounds bounds, List<Map<String,Object>> packages,
                           List<Map<String,Object>> selected, Map<String,String> previous,
                           Collection<String> added, Collection<String> updated) {
        var observed = new LinkedHashMap<String,String>();
        for (var p : packages) observed.put((String)p.get("path"),(String)p.get("info_hash"));
        if (observed.equals(previous)) return new Changes(null,List.of());
        var positions = new ArrayList<Integer>();
        boolean bounded = bounds.first() != null || bounds.last() != null;
        var changed = new HashSet<>(added);
        changed.addAll(updated);
        boolean fresh =
                previous == null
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
                    || (previous != null
                            ? !Objects.equals(id, previous.get(path))
                            : fresh ? latest.equals(p.get("end_date")) : changed.contains(path)))
                positions.add(i);
        }
        return new Changes(observed,positions);
    }

    public Proof proof(ScopeBounds.Bounds bounds, List<Map<String,Object>> packages, Set<String> ready,
                       Map<String,String> local, Map<String,String> prev, boolean market) {
        var daysByPosition = new TreeMap<Integer,Set<String>>();
        var wanted = new TreeSet<String>();
        var scheduled = new ArrayList<Integer>();
        String first = Objects.requireNonNullElse(bounds.first(), "0001-01-01");
        String last = Objects.requireNonNullElse(bounds.last(), "9999-12-31");
        for (int i = 0; i < packages.size(); i++) {
            var p = packages.get(i);
            String id = (String)p.get("info_hash");
            if (ready.contains(id)) continue;
            if (!market || !object(p,"rollup").isEmpty()
                    || !Objects.equals(id, local.getOrDefault(p.get("file"), id))
                    || !Objects.equals(id, prev.getOrDefault(p.get("path"), id))) scheduled.add(i);
            else {
                var dates = positive(p,first,last);
                daysByPosition.put(i, dates);
                wanted.addAll(dates);
            }
        }
        return new Proof(scheduled,daysByPosition,wanted);
    }

    public record Pending(String id, String kind, String start, String end) {}

    public List<String> resume(ScopeBounds.Bounds bounds, String expected, boolean allow, List<Pending> tasks) {
        return tasks.stream().filter(t -> (bounds.first() == null || t.end().compareTo(bounds.first()) >= 0)
                && (bounds.last() == null || t.start().compareTo(bounds.last()) <= 0)
                && ("auto".equals(expected) || t.kind().equals(expected) || allow && "day".equals(t.kind())))
                .map(Pending::id).toList();
    }
}
