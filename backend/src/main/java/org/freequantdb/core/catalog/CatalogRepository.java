package org.freequantdb.core.catalog;

import org.freequantdb.core.coverage.CoverageService;
import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.stereotype.Repository;

/** Each generation is one immutable local observation of a dataset. */
@Repository
public class CatalogRepository {
    private record Key(String generation, LocalDate day) {}
    private record Window(Integer firstYear, Integer lastYear, Integer year, Integer month) {}
    private record Snapshot(CoverageService.Prepared calendar, PackageCatalog packages, Map<Window, Map<String, Object>> windows) {}

    private final Map<Key, Snapshot> snapshots = lru(16);
    private final CoverageService service;

    public CatalogRepository(CoverageService service) {
        this.service = service;
    }

    private static <K,V> Map<K,V> lru(int limit) {
        return new LinkedHashMap<>(16, 0.75f, true) {
            protected boolean removeEldestEntry(Map.Entry<K,V> eldest) { return size() > limit; }
        };
    }

    synchronized Object read(CatalogController.Request request) {
        var key = new Key(request.generation(), request.today());
        var snapshot = snapshots.get(key);
        if (snapshot == null) {
            if (request.index() == null || request.packages() == null) {
                return Map.of("needs_snapshot", true);
            }
            var packages = CatalogSelection.activity(request.packages());
            var calendar = service.prepare(request.index(), packages, request.dataDir(), request.today());
            snapshot = new Snapshot(calendar, new PackageCatalog(request.index(), packages), lru(24));
            snapshots.put(key, snapshot);
        }
        if ("timeline".equals(request.operation())) {
            return snapshot.calendar().timeline();
        }
        if ("stats".equals(request.operation())) return snapshot.packages().summary().get("stats");
        if ("scope".equals(request.operation())) {
            var view = new LinkedHashMap<>(snapshot.packages().summary());
            view.put("coverage_timeline", snapshot.calendar().timeline());
            return view;
        }
        if ("browse".equals(request.operation())) {
            return snapshot.packages().page(request.filters());
        }
        var window = new Window(request.firstYear(), request.lastYear(), request.year(), request.month());
        var calendar = snapshot.calendar();
        return snapshot.windows().computeIfAbsent(window,
                w -> calendar.calculate(w.firstYear(), w.lastYear(), w.year(), w.month()));
    }
}
