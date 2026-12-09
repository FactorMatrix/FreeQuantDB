package org.freequantdb.core.catalog;

import static org.freequantdb.core.catalog.CatalogManifest.require;

import org.freequantdb.core.management.ManagementDomain;
import org.freequantdb.core.management.ScopeBounds;
import org.springframework.stereotype.Service;

import java.util.*;

/** Shared scope and per-day selection for Python readers, subscriptions and catalog views. */
@Service
public class CatalogSelection implements ManagementDomain {
    public Set<String> operations() {
        return Set.of(
                "catalog.days",
                "catalog.entries",
                "catalog.index_bounds",
                "catalog.manual",
                "catalog.publication_index");
    }

    public Object handle(String op, Map<String, Object> a) {
        return switch (op) {
            case "catalog.days" -> days(a);
            case "catalog.entries" -> entries(a);
            case "catalog.index_bounds" -> {
                require(
                        ((List<?>) a.get("frequencies")).contains(a.get("frequency")),
                        "Unsupported frequency: " + a.get("frequency"));
                var dates = new HashMap<>(a);
                if (a.get("year") != null) {
                    dates.remove("start_date");
                    dates.remove("end_date");
                } else dates.remove("month");
                yield ScopeBounds.resolve(dates);
            }
            case "catalog.publication_index" -> {
                var original = CatalogPresentation.object(a, "previous");
                var current = new LinkedHashMap<String, Object>();
                current.put("name", a.get("dataset"));
                for (String k :
                        List.of("name", "kind", "labels", "period_states", "provided_range"))
                    if (original.containsKey(k)) current.put(k, original.get(k));
                current.putAll(CatalogPresentation.object(a, "proposal"));
                yield current;
            }
            case "catalog.manual" -> {
                var records = new LinkedHashMap<>(CatalogPresentation.object(a, "records"));
                for (var d : CatalogPresentation.objects(a, "descriptors")) {
                    var path = (String) d.get("path");
                    require(
                            !Boolean.FALSE.equals(d.get("parent_visible")),
                            "Import dataset index "
                                    + d.get("parent")
                                    + " before its package "
                                    + path);
                    var old = CatalogPresentation.object(records, path);
                    if (old.isEmpty() || Boolean.TRUE.equals(old.get("hidden"))) {
                        var visible = new HashMap<String, Object>();
                        visible.put("digest", old.get("digest"));
                        visible.put("hidden", false);
                        records.put(path, visible);
                    }
                }
                yield records;
            }
            default -> throw new IllegalArgumentException("Unknown catalog selection operation");
        };
    }

    static List<Map<String, Object>> activity(List<Map<String, Object>> original) {
        List<Map<String, Object>> adjusted = original;
        for (int i = 0; i < original.size(); i++) {
            var row = original.get(i);
            if (!(row.get("transferring") instanceof Boolean active)) continue;
            if (adjusted == original) adjusted = new ArrayList<>(original);
            var updated = new LinkedHashMap<>(row);
            updated.put("task", active ? Map.of("status", "downloading") : null);
            updated.put("status", CatalogPresentation.status(updated));
            adjusted.set(i, updated);
        }
        return adjusted;
    }

    static Object days(Map<String, Object> a) {
        String first = (String) a.get("first"), last = (String) a.get("last");
        var packages = CatalogPresentation.objects(a, "packages");
        var dates = new TreeMap<String, List<Object>>();
        var rank = new HashMap<String, Integer>();
        for (int i = 0; i < packages.size(); i++) {
            var p = packages.get(i);
            int specificity = ((String) p.get("period")).length();
            for (var d : CatalogPresentation.object(p, "daily_rows").entrySet())
                if (d.getKey().compareTo(first) >= 0
                        && d.getKey().compareTo(last) <= 0
                        && specificity >= rank.getOrDefault(d.getKey(), 0)) {
                    dates.put(d.getKey(), List.of(i, d.getValue()));
                    rank.put(d.getKey(), specificity);
                }
        }
        return dates;
    }

    private static Object entries(Map<String, Object> a) {
        var positions = new ArrayList<Integer>();
        var items = CatalogPresentation.objects(a, "packages");
        for (int i = 0; i < items.size(); i++) {
            var p = items.get(i);
            if (a.get("dataset") != null && !Objects.equals(a.get("dataset"), p.get("dataset"))
                    || a.get("frequency") != null
                            && !Objects.equals(a.get("frequency"), p.get("frequency"))) continue;
            if (a.get("first") instanceof String first
                    && (!(p.get("end_date") instanceof String end) || end.compareTo(first) < 0))
                continue;
            if (a.get("last") instanceof String last
                    && (!(p.get("start_date") instanceof String start)
                            || start.compareTo(last) > 0)) continue;
            positions.add(i);
        }
        return positions;
    }
}
