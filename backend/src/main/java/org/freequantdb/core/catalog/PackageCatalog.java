package org.freequantdb.core.catalog;

import java.util.*;
import java.util.stream.IntStream;

/** Paginate a dataset's observed packages without walking the storage mount. */
final class PackageCatalog {
    record Filters(String year, String month, String status, String start, String end, int offset, int limit) {}
    private record Item(int position, String period, String start, String end, String status, List<String> months) {}

    private final List<Item> items;
    private final Map<String, Set<String>> monthsByYear = new TreeMap<>(Comparator.reverseOrder());

    private final Map<String,Object> index;
    private final List<Map<String,Object>> packages;
    private Map<String,Object> summary;

    Map<String,Object> summary() {
        if (summary == null) summary = CatalogPresentation.scope(index, packages);
        return summary;
    }

    PackageCatalog(Map<String,Object> index, List<Map<String, Object>> packages) {
        this.index = index;
        this.packages = packages;
        items = new ArrayList<>(packages.size());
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
            monthsByYear.computeIfAbsent(period.substring(0, 4), y -> new TreeSet<>()).addAll(months);
            items.add(new Item(items.size(), period, start, end, (String) p.get("status"), months));
        }
        items.sort(Comparator.comparing(Item::end).thenComparing(Item::period).reversed());
    }

    Map<String, Object> page(Filters f) {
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
