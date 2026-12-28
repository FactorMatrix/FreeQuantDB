package org.freequantdb.modules.catalog.service;

import org.freequantdb.common.SdkOperation;

import static org.freequantdb.modules.catalog.model.CatalogManifest.require;

import org.springframework.stereotype.Service;

import java.util.*;

/** Shared scope and per-day selection for Python readers, subscriptions and catalog views. */
@Service
public class CatalogSelection {

    @SdkOperation("catalog.days")
    public Object catalogDays(Map<String, Object> a) {
        return days(a);
    }

    @SdkOperation("catalog.entries")
    public Object catalogEntries(Map<String, Object> a) {
        return entries(a);
    }

    public Object indexBounds(Map<String, Object> a) {
        require(
                ((List<?>) a.get("frequencies")).contains(a.get("frequency")),
                "Unsupported frequency: " + a.get("frequency"));
        var dates = new HashMap<>(a);
        if (a.get("year") != null) {
            dates.remove("start_date");
            dates.remove("end_date");
        } else dates.remove("month");
        return ScopeBounds.resolve(dates);
    }

    public Object catalogManual(Map<String, Object> a) {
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
            if (old.isEmpty() || Boolean.TRUE.equals(old.get("hidden")) || d.containsKey("catalog_labels")) {
                var visible = new HashMap<String, Object>(old);
                if (!visible.containsKey("digest")) visible.put("digest", null);
                visible.put("hidden", false);
                if (d.containsKey("catalog_labels")) visible.put("catalog_labels", d.get("catalog_labels"));
                records.put(path, visible);
            }
        }
        return records;
    }

    public Object publicationIndex(Map<String, Object> a) {
        var original = CatalogPresentation.object(a, "previous");
        var current = new LinkedHashMap<String, Object>();
        current.put("name", a.get("dataset"));
        for (String k :
                List.of("name", "kind", "frequency", "period_states", "provided_range"))
            if (original.containsKey(k)) current.put(k, original.get(k));
        current.putAll(CatalogPresentation.object(a, "proposal"));
        return current;
    }

    static Object days(Map<String, Object> a) {
        String first = (String) a.get("first"), last = (String) a.get("last");
        var packages = CatalogPresentation.objects(a, "packages");
        return days(first, last, packages);
    }

    static Map<String, List<Object>> days(
            String first, String last, List<Map<String, Object>> packages) {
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
            String pkgScope = p.get("scope") instanceof String s ? s : null;
            String reqScope = a.get("scope") instanceof String s && !s.isBlank() ? s : null;
            String reqDataset = a.get("dataset") instanceof String s && !s.isBlank() ? s : null;
            String reqFreq = a.get("frequency") instanceof String s && !s.isBlank() ? s : null;
            if (reqScope != null) {
                if (pkgScope == null || !(pkgScope.equals(reqScope) || pkgScope.startsWith(reqScope + "/")))
                    continue;
            } else if (reqDataset != null) {
                if (pkgScope != null) {
                    String expected = reqFreq != null ? reqDataset + "/" + reqFreq : reqDataset;
                    boolean match = reqFreq != null
                            ? pkgScope.equals(expected)
                            : pkgScope.equals(reqDataset) || pkgScope.startsWith(reqDataset + "/");
                    if (!match) continue;
                } else {
                    if (!Objects.equals(reqDataset, p.get("dataset"))
                            || reqFreq != null && !Objects.equals(reqFreq, p.get("frequency"))) continue;
                }
            } else if (reqFreq != null && !Objects.equals(reqFreq, p.get("frequency"))) {
                continue;
            }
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
