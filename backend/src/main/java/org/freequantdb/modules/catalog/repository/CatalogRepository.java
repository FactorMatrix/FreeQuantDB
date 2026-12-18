package org.freequantdb.modules.catalog.repository;

import org.freequantdb.modules.catalog.controller.CatalogController;
import org.freequantdb.modules.catalog.service.CatalogPresentation;
import org.freequantdb.modules.catalog.service.PackageCatalog;
import org.freequantdb.modules.query.service.CoverageService;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.stereotype.Repository;

/** Each generation is one immutable local observation of a dataset. */
@Repository
public class CatalogRepository {
    private record Key(String generation, LocalDate day) {}
    private record Window(Integer firstYear, Integer lastYear, Integer year, Integer month, Map<Integer, Boolean> activity) {}
    private record Snapshot(CoverageService.Prepared calendar, PackageCatalog packages, Map<String, Object> index,
                            List<Map<String, Object>> evidence, Map<Window, Map<String, Object>> windows) {}
    private record Change(int position, Map<String, Object> original, Map<String, Object> projected, String download) {
        CoverageService.Activity asActivity(LocalDate today) {
            String period = (String) original.get("period");
            String from = (String) original.get("start_date");
            return new CoverageService.Activity(position, period, (String) original.get("status"),
                    (String) projected.get("status"), download, from.compareTo(today.toString()) <= 0,
                    original.get("daily_rows") instanceof Map<?, ?> rows ? rows : Map.of());
        }
    }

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

    public synchronized Object read(CatalogController.Request request) {
        var key = new Key(request.generation(), request.today());
        var snapshot = snapshots.get(key);
        if (snapshot == null) {
            if (request.index() == null || request.packages() == null) {
                return Map.of("needs_snapshot", true);
            }
            var packages = request.packages();
            var calendar = service.prepare(request.index(), packages, request.dataDir(), request.today());
            snapshot = new Snapshot(calendar, new PackageCatalog(request.index(), packages), request.index(), packages, lru(24));
            snapshots.put(key, snapshot);
        }
        var current = snapshot;
        Map<Integer, Boolean> activity = request.activity() == null ? Map.of() : Map.copyOf(request.activity());
        if (request.operation() == null) {
            var window = new Window(request.firstYear(), request.lastYear(), request.year(), request.month(), activity);
            return current.windows().computeIfAbsent(window, w -> current.calendar().calculate(
                    w.firstYear(), w.lastYear(), w.year(), w.month(),
                    changes(current, w.activity()).stream().map(change -> change.asActivity(request.today())).toList()));
        }

        var changes = changes(snapshot, activity);
        if ("timeline".equals(request.operation())) return timeline(snapshot, changes, request.today());
        var packages = snapshot.packages();
        if (!changes.isEmpty()) {
            var updated = new ArrayList<>(snapshot.evidence());
            for (var change : changes) updated.set(change.position(), change.projected());
            packages = new PackageCatalog(snapshot.index(), updated);
        }
        if ("stats".equals(request.operation())) return packages.summary().get("stats");
        if ("scope".equals(request.operation())) {
            var view = new LinkedHashMap<>(packages.summary());
            view.put("coverage_timeline", timeline(snapshot, changes, request.today()));
            return view;
        }
        return packages.page(request.filters());
    }

    private static Object timeline(Snapshot snapshot, List<Change> changes, LocalDate today) {
        return snapshot.calendar().timeline(changes.stream().map(change -> change.asActivity(today)).toList());
    }

    private static List<Change> changes(Snapshot snapshot, Map<Integer, Boolean> input) {
        if (input.isEmpty()) return List.of();
        var changes = new ArrayList<Change>(input.size());
        for (var entry : input.entrySet()) {
            int position = entry.getKey();
            if (position < 0 || position >= snapshot.evidence().size()) {
                throw new IllegalArgumentException("无效的数据包活动记录。");
            }
            var original = snapshot.evidence().get(position);
            Object local = original.get("local_status");
            if (!("missing".equals(local) || "new_version".equals(local)) || !"available".equals(original.get("magnet_status"))) {
                throw new IllegalArgumentException("无效的数据包活动记录。");
            }
            var facts = new LinkedHashMap<String, Object>();
            facts.put("local_status", local);
            facts.put("magnet_status", "available");
            Object task = entry.getValue() ? Map.of("status", "downloading") : null;
            facts.put("task", task);
            var updated = new LinkedHashMap<>(original);
            updated.put("task", task);
            updated.put("status", CatalogPresentation.status(facts));
            changes.add(new Change(position, original, updated, CoverageService.downloadStatus(facts)));
        }
        return changes;
    }
}
