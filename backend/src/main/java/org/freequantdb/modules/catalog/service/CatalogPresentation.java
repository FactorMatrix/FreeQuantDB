package org.freequantdb.modules.catalog.service;

import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.TaskView;

import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.util.*;

/** Project package evidence, then summarize a catalog without touching its files. */
@Service
public class CatalogPresentation {
    private static final Set<String> RUNNING =
            Set.of(
                    "queued",
                    "fetching_metadata",
                    "downloading",
                    "checking",
                    "moving",
                    "retry_wait",
                    "preparing");
    private static final List<String> PRIORITY =
            List.of("anomaly", "revision", "no_peers", "downloading", "missing", "local");

    @SdkOperation("catalog.rows")
    public Object catalogRows(Map<String, Object> args) {
        return objects(args, "packages").stream().map(CatalogPresentation::project).toList();
    }

    public Object catalogOverview(Map<String, Object> args) {
        return overview(args);
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> object(Map<String, Object> row, String key) {
        return row.get(key) instanceof Map<?, ?> map ? (Map<String, Object>) map : Map.of();
    }

    @SuppressWarnings("unchecked")
    public static List<Map<String, Object>> objects(Map<String, Object> row, String key) {
        return row.get(key) instanceof List<?> list ? (List<Map<String, Object>>) list : List.of();
    }

    public static long number(Map<String, ?> row, String key) {
        return row.get(key) instanceof Number n ? n.longValue() : 0;
    }

    public static String status(Map<String, Object> p) {
        var local = p.get("local_status");
        var magnet = p.get("magnet_status");
        if ("invalid".equals(local) || "invalid".equals(magnet)) return "anomaly";
        var task = object(p, "task");
        var state = task.get("status");
        if ("waiting_peers".equals(state) || "waiting_metadata_peers".equals(state))
            return "no_peers";
        if (state instanceof String s && RUNNING.contains(s)) return "downloading";
        if ("new_version".equals(local) || "new_version".equals(p.get("version_status")))
            return "revision";
        if (task.get("reason") instanceof String reason
                && reason.contains("no_available_peers")
                && !"current".equals(p.get("version_status"))) return "no_peers";
        if ("available".equals(local)) return "local";
        return "missing".equals(local) && "available".equals(magnet) ? "missing" : "pending";
    }

    public static Map<String, Object> project(Map<String, Object> p) {
        var observed = object(p, "observed");
        Object range = null;
        if ("available".equals(p.get("local_status"))) {
            var start = Optional.ofNullable(observed.get("start_date")).orElse(p.get("start_date"));
            var end = Optional.ofNullable(observed.get("end_date")).orElse(p.get("end_date"));
            if (start != null && end != null) range = List.of(start, end);
        } else if ("new_version".equals(p.get("local_status"))
                && number(observed, "size_bytes") != 0) {
            range = p.get("previous_range");
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("status", status(p));
        result.put("local_range", range);
        if (object(p, "task").containsKey("entry")) result.put("task", TaskView.project(p.get("task")));
        result.put("coverage_download_status", CoverageService.downloadStatus(p));
        return result;
    }

    static String max(String a, String b) {
        return a == null || (b != null && a.compareTo(b) < 0) ? b : a;
    }

    private static String min(String a, String b) {
        return a == null || (b != null && a.compareTo(b) > 0) ? b : a;
    }

    private record Span(String start, String end) {}

    static Map<String, Object> scope(
            Map<String, Object> index, List<Map<String, Object>> packages) {
        var counts = new TreeMap<String, Long>();
        var periods = new TreeMap<String, Long>();
        var years = new TreeMap<String, Map<String, Long>>();
        var localRanges = new ArrayList<Span>();
        var coverage = new ArrayList<Span>();
        String start = null, end = null, latestMagnet = null, latestDay = null, latestEmpty = null;
        long local = 0, bytes = 0, magnets = 0, pending = 0, rows = 0;
        boolean known = true;
        for (var p : packages) {
            var status = (String) p.get("status");
            var kind = (String) p.get("period_kind");
            var from = (String) p.get("start_date");
            var to = (String) p.get("end_date");
            var localState = (String) p.get("local_status");
            counts.merge(status, 1L, Long::sum);
            periods.merge(kind, 1L, Long::sum);
            years.computeIfAbsent(((String) p.get("period")).substring(0, 4), k -> new TreeMap<>())
                    .merge(status, 1L, Long::sum);
            start = min(start, from);
            end = max(end, to);
            if (from == null || to == null || p.get("rows") == null) known = false;
            else {
                coverage.add(new Span(from, to));
                rows += number(p, "rows");
            }
            if ("available".equals(localState)
                    || "invalid".equals(localState)
                    || "new_version".equals(localState)) {
                local++;
                bytes += number(object(p, "observed"), "size_bytes");
            }
            if (p.get("local_range") instanceof List<?> r)
                localRanges.add(new Span((String) r.get(0), (String) r.get(1)));
            if ("available".equals(p.get("magnet_status"))) {
                magnets++;
                latestMagnet = max(latestMagnet, to);
                if ("day".equals(kind)) latestDay = max(latestDay, to);
            }
            if ("available".equals(localState)
                    && !"available".equals(p.get("coverage_status"))
                    && !"verified".equals(p.get("coverage_status"))) pending++;
        }
        coverage.sort(Comparator.comparing(Span::start));
        for (int i = 1; known && i < coverage.size(); i++)
            if (coverage.get(i - 1).end.compareTo(coverage.get(i).start) >= 0) known = false;
        for (var state : object(index, "period_states").entrySet()) {
            Object v = state.getValue();
            boolean isZero = v instanceof Number n && n.longValue() == 0L;
            if (isZero || "empty".equals(v)) {
                String k = state.getKey();
                if (k.length() == 4 || k.length() == 6 || k.length() == 8) {
                    var p = org.freequantdb.modules.catalog.model.CatalogManifest.bounds(k);
                    latestEmpty = max(latestEmpty, p.end().toString());
                } else {
                    latestEmpty = max(latestEmpty, k);
                }
            }
        }

        localRanges.sort(Comparator.comparing(Span::start).thenComparing(Span::end));
        var ranges = new ArrayList<Span>();
        for (var span : localRanges) {
            int i = ranges.size() - 1;
            if (i >= 0
                    && LocalDate.parse(span.start).toEpochDay()
                            <= LocalDate.parse(ranges.get(i).end).toEpochDay() + 1)
                ranges.set(i, new Span(ranges.get(i).start, max(ranges.get(i).end, span.end)));
            else ranges.add(span);
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("published", packages.size());
        result.put("local", local);
        result.put("bytes", bytes);
        result.put(
                "local_ranges",
                ranges.stream()
                        .map(r -> Map.of("start_date", r.start, "end_date", r.end))
                        .toList());
        result.put("published_rows", known ? rows : null);
        result.put(
                "published_instruments",
                packages.size() == 1
                        ? packages.get(0).get("instruments")
                        : index.get("instruments"));
        result.put("start_date", start);
        result.put("end_date", end);
        result.put("latest_published", end);
        result.put("latest_magnet", latestMagnet);
        result.put("latest_local", ranges.isEmpty() ? null : ranges.get(ranges.size() - 1).end);
        result.put(
                "status",
                PRIORITY.stream().filter(counts::containsKey).findFirst().orElse("pending"));
        result.put("counts", counts);
        result.put("period_counts", periods);
        result.put("downloadable", magnets);
        result.put("coverage_pending", pending);
        var view = new LinkedHashMap<String, Object>();
        view.put("stats", result);
        view.put("years", years);
        view.put("event_dataset", "event".equals(index.get("kind")));
        var release = new LinkedHashMap<String, Object>();
        release.put("scope", index.get("scope"));
        release.put("day", latestDay);
        release.put("empty", latestEmpty);
        view.put("release", release);
        return view;
    }

    static Map<String, Object> overview(Map<String, Object> args) {
        var scopes = objects(args, "scopes");
        var totals = new LinkedHashMap<String, Object>();
        var sums = new TreeMap<String, Long>();
        String latestLocal = null, latest = null;
        long publishedScopes = 0;
        for (var s : scopes) {
            for (String k : List.of("published", "local", "bytes", "coverage_pending"))
                sums.merge(k, number(s, k), Long::sum);
            for (String k : List.of("missing", "anomaly", "revision", "no_peers"))
                sums.merge(k, number(object(s, "counts"), k), Long::sum);
            if (number(s, "published") > 0) publishedScopes++;
            latestLocal = max(latestLocal, (String) s.get("latest_local"));
            latest = max(latest, max((String) s.get("day"), (String) s.get("empty")));
        }
        totals.put("registered", scopes.size());
        totals.put("published_datasets", publishedScopes);
        totals.put("local_files", number(sums, "local"));
        totals.put("latest_local", latestLocal);
        for (var k :
                List.of(
                        "published",
                        "bytes",
                        "coverage_pending",
                        "missing",
                        "anomaly",
                        "revision",
                        "no_peers")) totals.put(k, number(sums, k));
        Object release = null;
        if (latest != null) {
            var missing = new TreeSet<String>();
            int available = 0, empty = 0;
            for (var s : scopes) {
                if (latest.equals(s.get("day"))) available++;
                else if (latest.equals(s.get("empty"))) empty++;
                else missing.add((String) s.get("scope"));
            }
            release =
                    Map.of(
                            "date",
                            latest,
                            "expected",
                            scopes.size(),
                            "available",
                            available,
                            "no_increment",
                            empty,
                            "missing_scopes",
                            missing);
        }
        var issues =
                objects(args, "issues").stream()
                        .filter(
                                i ->
                                        "dataset_descriptor".equals(i.get("code"))
                                                || "package_descriptor".equals(i.get("code")))
                        .toList();
        var tasks = new TreeMap<String, Long>();
        var receiving = new TreeSet<String>();
        for (var t : objects(args, "tasks")) {
            var status = (String) t.get("status");
            tasks.merge(status, 1L, Long::sum);
            if ("downloading".equals(status)) receiving.add((String) t.get("id"));
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("totals", totals);
        result.put("latest_daily_magnets", release);
        result.put("issues", issues.stream().limit(20).toList());
        result.put("issue_count", issues.size());
        result.put("task_counts", tasks);
        result.put("latest_task", TaskView.project(args.get("latestTask")));
        if (Boolean.TRUE.equals(args.get("include_activity")))
            result.put("activity", Map.of("ids", receiving, "failed", number(tasks, "failed")));
        return result;
    }
}
