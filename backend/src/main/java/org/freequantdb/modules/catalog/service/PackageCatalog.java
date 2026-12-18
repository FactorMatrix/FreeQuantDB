package org.freequantdb.modules.catalog.service;

import java.util.*;
import java.util.stream.IntStream;

/** Paginate a dataset's observed packages without walking the storage mount. */
public final class PackageCatalog {
    public record Filters(String year, String month, String status, String start, String end, int offset, int limit) {}
    private record Item(int position, String period, String start, String end, String status, List<String> months) {}

    private List<Item> items;
    private Map<String, Set<String>> monthsByYear;

    private final Map<String,Object> index;
    private final List<Map<String,Object>> packages;
    private Map<String,Object> summary;

    public synchronized Map<String,Object> summary() {
        if (summary == null) summary = CatalogPresentation.scope(index, packages);
        return summary;
    }

    public PackageCatalog(Map<String,Object> index, List<Map<String, Object>> packages) {
        this.index = index;
        this.packages = packages;
    }

    private void indexBrowse() {
        if (items != null) return;
        var ordered = new ArrayList<Item>(packages.size());
        var availableMonths = new TreeMap<String, Set<String>>(Comparator.reverseOrder());
        for (var p : packages) {
            var period = (String) p.get("period");
            var start = (String) p.get("start_date");
            var end = (String) p.get("end_date");
            List<String> months;
            if (period.length() == 4) {
                int first = Integer.parseInt(start.substring(5, 7));
                int last = Integer.parseInt(end.substring(5, 7));
                months = IntStream.rangeClosed(first, last).mapToObj(i -> i < 10 ? "0" + i : "" + i).toList();
            } else {
                months = List.of(period.substring(4, 6));
            }
            availableMonths.computeIfAbsent(period.substring(0, 4), y -> new TreeSet<>()).addAll(months);
            ordered.add(new Item(ordered.size(), period, start, end, (String) p.get("status"), months));
        }
        ordered.sort(Comparator.comparing(Item::end).thenComparing(Item::period).reversed());
        items = ordered;
        monthsByYear = availableMonths;
    }

    public Map<String, Object> page(Filters f) {
        indexBrowse();
        var selected = new ArrayList<Integer>();
        int total = 0;
        for (var item : items) {
            if (f.year() != null && !item.period().substring(0, 4).equals(f.year())) continue;
            if (f.month() != null && !item.months().contains(f.month())) continue;
            if (f.status() != null && !f.status().equals(item.status())) continue;
            if (f.start() != null && item.end().compareTo(f.start()) < 0) continue;
            if (f.end() != null && item.start().compareTo(f.end()) > 0) continue;
            if (total >= f.offset() && selected.size() < f.limit()) selected.add(item.position());
            total++;
        }
        return Map.of("positions", selected, "total", total, "limit", f.limit(), "offset", f.offset(),
                      "years", monthsByYear.keySet(), "year_months", monthsByYear);
    }
}
