package org.freequantdb.modules.catalog.service;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.torrent.TransferWorker;
import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.catalog.model.CatalogEvidence;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.download.repository.TaskStorage;
import org.freequantdb.modules.query.service.CoverageService;
import org.freequantdb.modules.storage.model.LocalFileEvidence;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.*;
import org.springframework.stereotype.Service;

import static org.freequantdb.modules.catalog.service.CatalogPresentation.object;
import static org.freequantdb.modules.catalog.service.CatalogPresentation.objects;

/** Join published packages with local inventory and the worker's authorized transfer session in one JVM. */
@Service
public class CatalogInspection implements ManagementDomain {
    private final java.util.concurrent.ExecutorService queryWorkers = java.util.concurrent.Executors.newFixedThreadPool(2);
    @jakarta.annotation.PreDestroy void stopQueries() { queryWorkers.shutdownNow(); }

    private final LocalCatalogScan scanner;
    private final InventoryQueryStorage inventory;
    private final TransferWorker transfers;
    private final TaskStorage tasks;
    private final AsyncOperations jobs;
    private final CoverageService coverage;
    private final CatalogPresentation presentation;
    private final LocalCatalogFiles files;
    private final org.freequantdb.modules.query.service.WorkbenchQueries queries;

    public CatalogInspection(LocalCatalogScan scanner, InventoryQueryStorage inventory, TransferWorker transfers,
                             TaskStorage tasks, AsyncOperations jobs, CoverageService coverage, CatalogPresentation presentation,
                             LocalCatalogFiles files, org.freequantdb.modules.query.service.WorkbenchQueries queries) {
        this.scanner = scanner;
        this.inventory = inventory;
        this.transfers = transfers;
        this.tasks = tasks;
        this.jobs = jobs;
        this.coverage = coverage;
        this.presentation = presentation;
        this.files = files;
        this.queries = queries;
    }

    private final Map<String,WorkbenchScopeCache> workspaces = new LinkedHashMap<>(8, .75f, true);
    private synchronized WorkbenchScopeCache workspace(Map<String,Object> args) {
        if (!(args.get("workspace") instanceof String id)) return null;
        var cache = workspaces.computeIfAbsent(id, unused -> new WorkbenchScopeCache());
        if (workspaces.size() > 16) workspaces.remove(workspaces.keySet().iterator().next());
        return cache;
    }
    public Set<String> operations() { return Set.of("catalog.inspect_files", "workbench.catalog_rows", "workbench.catalog_summary",
            "workbench.scope_read", "workbench.scope_browse", "workbench.invalidate_scopes",
            "workbench.dataset", "workbench.instruments", "workbench.package", "workbench.query"); }

    public Object handle(String op, Map<String,Object> args) {
        var cache = workspace(args);
        if (op.equals("workbench.invalidate_scopes")) {
            if (cache != null) cache.invalidate();
            return true;
        }
        java.util.function.Supplier<Map<String,Object>> view = () -> {
            try {
                long version = cache == null ? 0 : cache.generation();
                String root = (String)args.get("root");
                if (op.equals("workbench.query")) {
                    var options = object(args,"query");
                    var path = Path.of(root);
                    var generation = LocalCatalogFiles.stamp(path);
                    var index = files.queryIndex(path,(String)args.get("primary"),options);
                    var scoped = new HashMap<>(args);
                    scoped.put("scope",index.get("scope"));
                    var result = queries.query(root,Path.of(database(args)),index,options,() -> scope(scoped,null).packages());
                    if (!Objects.equals(generation,LocalCatalogFiles.stamp(path)))
                        throw new IllegalArgumentException("磁力目录正在更新，请稍后刷新。");
                    return result;
                }
                if (Set.of("workbench.scope_read", "workbench.scope_browse", "workbench.dataset", "workbench.instruments").contains(op)) {
                    var item = scope(args,cache);
                    if (op.equals("workbench.instruments"))
                        return queries.instruments(root,Path.of(database(args)),item.index(),item.packages());
                    Object value = switch(op) {
                        case "workbench.scope_browse" -> browse(item,args);
                        case "workbench.dataset" -> queries.dataset(root,Path.of(database(args)),item.index(),item.packages(),object(item.catalog().summary(),"stats"));
                        default -> Map.of("index",item.index(),"packages",item.packages(),"stats",item.catalog().summary().get("stats"));
                    };
                    return Map.of("value",value);
                }
                var inspected = inspect(args);
                if ("catalog.inspect_files".equals(op)) return Map.of("value", inspected);
                project(inspected, args);
                if (op.equals("workbench.package")) {
                    var row = objects(inspected,"packages").stream().filter(p -> Objects.equals(p.get("path"),args.get("path")))
                            .findFirst().orElseThrow(() -> new IllegalArgumentException("当前目录中没有数据包 " + args.get("path")));
                    var index = objects(inspected,"datasets").stream().filter(i -> Objects.equals(row.get("scope"),i.get("scope")))
                            .findFirst().orElseThrow();
                    return Map.of("value",queries.pack(root,Path.of(database(args)),index,row));
                }
                if ("workbench.catalog_rows".equals(op)) return Map.of("value", inspected);
                return Map.of("value", summary(inspected, args, cache, version));
            } catch (IOException error) { throw new UncheckedIOException(error.getMessage(), error); }
        };
        return op.equals("workbench.query") || op.equals("workbench.instruments")
                ? jobs.submit(queryWorkers,view) : jobs.submit(view);
    }

    private WorkbenchScopeCache.Scope scope(Map<String,Object> args, WorkbenchScopeCache cache) throws IOException {
        String name = (String)args.get("scope");
        WorkbenchScopeCache.Loader load = () -> {
            var inspected = inspect(args);
            project(inspected,args);
            var index = objects(inspected,"datasets").stream().filter(i -> name.equals(i.get("scope"))).findFirst()
                    .orElseThrow(() -> new IllegalArgumentException("数据集目录中没有 " + name));
            return new WorkbenchScopeCache.Scope(index,objects(inspected,"packages"));
        };
        return cache == null ? load.read() : cache.read(name,load);
    }

    public Map<String,Object> buildOverview(Map<String,Object> args) throws IOException {
        var cache = workspace(args);
        long version = cache == null ? 0 : cache.generation();
        var inspected = inspect(args);
        project(inspected, args);
        return summary(inspected, args, cache, version);
    }

    @SuppressWarnings("unchecked")
    public Map<String,Object> inspect(Map<String,Object> args) throws IOException {
        var options = new HashMap<>(args);
        options.put("include_file_stat", true);
        var result = new LinkedHashMap<>(scanner.scan(options));
        var packages = objects(result, "packages");
        var ids = packages.stream().map(p -> p.get("info_hash")).filter(Objects::nonNull).distinct().toList();
        String db = database(args);
        boolean history = Boolean.TRUE.equals(args.get("history"));
        List<Map<String,Object>> records = history || !ids.isEmpty()
                ? (List<Map<String,Object>>) tasks.handle(history ? "storage.task_overview" : "storage.task_by_ids", Map.of("path", db, "ids", ids))
                : List.of();
        var transferArgs = new HashMap<>(args);
        transferArgs.put("tasks", records);
        var views = records.isEmpty() ? records : (List<Map<String,Object>>)transfers.handle("downloads.task_views", transferArgs);
        var byId = new HashMap<Object,Map<String,Object>>();
        var visible = new ArrayList<Map<String,Object>>();
        for (var task : views) {
            var flag = task.remove("history_visible");
            if (flag instanceof Number n && n.intValue() != 0 || Boolean.TRUE.equals(flag)) visible.add(task);
            byId.put(task.get("id"), task);
        }
        if (history) result.put("visible_tasks", visible);
        if (packages.isEmpty()) return result;
        var selected = new HashMap<String,Object>(); selected.put("path", db);
        var indexes = objects(result, "datasets");
        if (!indexes.isEmpty() && (args.get("scope") != null || args.get("path") != null)) {
            var index = indexes.get(0);
            selected.put("scope", List.of(index.get("dataset"), index.get("frequency")));
        }
        var active = (Map<String,List<?>>) inventory.handle("inventory.active_files", selected);
        var rows = new ArrayList<Map<String,Object>>(packages.size());
        for (var pack : packages) {
            var row = new LinkedHashMap<>(pack);
            var stat = row.remove("_file_stat");
            row.put("task", byId.get(row.get("info_hash")));
            var previous = active.get(row.get("file"));
            boolean same = previous != null && previous.size() == 3 && stat instanceof List<?> stamp && stamp.size() == 2
                    && CatalogPresentation.number(object(row, "observed"), "rows") > 0
                    && sameNumber(stamp.get(0), previous.get(1)) && sameNumber(stamp.get(1), previous.get(2));
            var evidence = new LinkedHashMap<>(row);
            evidence.put("local_hash", previous == null ? null : previous.get(0));
            evidence.put("same_file", same);
            var decision = CatalogEvidence.version(evidence);
            var issue = decision.remove("issue");
            if (issue != null) {
                var issues = new ArrayList<>((List<Object>) row.get("issues"));
                issues.add(issue); row.put("issues", issues);
            }
            row.putAll(decision);
            rows.add(row);
        }
        result.put("packages", rows);
        return result;
    }

    private static String database(Map<String,Object> args) throws IOException {
        return LocalFileEvidence.checked(Path.of((String)args.get("root")), ".state/state/index.sqlite3").toString();
    }
    private static boolean sameNumber(Object a, Object b) {
        return a instanceof Number x && b instanceof Number y && x.longValue() == y.longValue();
    }

    public static Map<String,Object> taskFacts(Map<String,Object> task) {
        if (task == null) return null;
        var facts = new LinkedHashMap<String,Object>();
        var body = object(task, "body");
        for (var key : List.of("id", "status", "reason", "progress", "attempts", "updated_at", "metrics")) facts.put(key, task.get(key));
        facts.put("kind", body.get("kind")); facts.put("origin", body.get("origin"));
        facts.put("entry", body.get("entry"));
        return facts;
    }

    private void project(Map<String,Object> result, Map<String,Object> args) throws IOException {
        var packages = objects(result, "packages");
        var old = packages.stream().filter(p -> "new_version".equals(p.get("local_status")))
                .map(p -> p.get("local_hash")).filter(Objects::nonNull).distinct().toList();
        var prior = old.isEmpty() ? Map.<String,Object>of() :
                CatalogManifest.map(inventory.handle("inventory.by_hash", Map.of("path", database(args), "ids", old)));
        for (var row : packages) {
            var evidence = new LinkedHashMap<>(row);
            evidence.put("task", row.get("task") == null ? null : taskFacts(object(row, "task")));
            var previous = row.get("local_hash") == null ? Map.of() : object(prior, (String)row.get("local_hash"));
            if (!previous.isEmpty()) evidence.put("previous_range", List.of(previous.get("start_date"), previous.get("end_date")));
            var projected = CatalogPresentation.project(evidence);
            if (args.get("path") == null) projected.remove("coverage_download_status");
            row.putAll(projected);
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String,Object> browse(WorkbenchScopeCache.Scope scope, Map<String,Object> args) {
        var input = object(args, "filters");
        long offset = bounded(input.get("offset"),0,Long.MAX_VALUE);
        int limit = (int)bounded(input.get("limit"),1,200);
        String first = filterDate(input.get("start")), last = filterDate(input.get("end"));
        if (first != null && last != null && first.compareTo(last)>0) throw new IllegalArgumentException("开始日期不能晚于结束日期");
        String month = Objects.toString(input.get("month"),"");
        if (month.length()==1) month="0" + month;
        var filters = new PackageCatalog.Filters(Objects.toString(input.get("year"),null), month.isEmpty()?null:month,
                (String)input.get("status"),first,last,(int)Math.min(offset,scope.packages().size()),limit);
        Map<String,Object> page;
        synchronized (scope.catalog()) { page = new LinkedHashMap<>(scope.catalog().page(filters)); }
        var positions = (List<Integer>) page.remove("positions");
        page.put("items", positions.stream().map(scope.packages()::get).toList());
        page.put("offset", offset);
        return page;
    }

    private static long bounded(Object value,long min,long max) {
        return new java.math.BigInteger(value.toString()).min(java.math.BigInteger.valueOf(max)).max(java.math.BigInteger.valueOf(min)).longValue();
    }
    private static String filterDate(Object raw) {
        String date=Objects.toString(raw,"");
        return date.isEmpty() ? null : LocalDate.parse(date,date.matches("[0-9]{8}") ?
                java.time.format.DateTimeFormatter.BASIC_ISO_DATE : java.time.format.DateTimeFormatter.ISO_LOCAL_DATE).toString();
    }

    private Map<String,Object> summary(Map<String,Object> inspected, Map<String,Object> args,
                                       WorkbenchScopeCache cache, long version) {
        var today = LocalDate.parse((String) args.get("today"));
        var byScope = new HashMap<Object,List<Map<String,Object>>>();
        for (var row : objects(inspected,"packages")) byScope.computeIfAbsent(row.get("scope"), k -> new ArrayList<>()).add(row);
        var scopes = new ArrayList<Map<String,Object>>();
        var datasets = new ArrayList<Map<String,Object>>();
        var scopesToCache = new LinkedHashMap<String,WorkbenchScopeCache.Scope>();
        for (var index : objects(inspected,"datasets")) {
            var packages = byScope.getOrDefault(index.get("scope"), List.of());
            var item = new WorkbenchScopeCache.Scope(index, packages);
            scopesToCache.put((String) index.get("scope"), item);
            var view = new LinkedHashMap<>(item.catalog().summary());
            var stats = CatalogManifest.map(view.remove("stats"));
            var release = new LinkedHashMap<>(CatalogManifest.map(view.remove("release")));
            for (var key : List.of("published","local","bytes","coverage_pending","counts","latest_local")) release.put(key, stats.get(key));
            scopes.add(release);
            var detail = new LinkedHashMap<>(index);
            detail.putAll(stats); detail.putAll(view);
            detail.put("coverage_timeline", coverage.prepare(index, packages, (String)args.get("root"), today).timeline(List.of()));
            datasets.add(detail);
        }
        if (cache != null) cache.publish(version, scopesToCache);
        var history = objects(inspected, "visible_tasks");
        var fields = new LinkedHashMap<String,Object>();
        fields.put("scopes", scopes); fields.put("issues", inspected.get("issues"));
        fields.put("tasks", history); fields.put("include_activity", args.get("activity"));
        fields.put("latestTask", history.isEmpty() ? null : taskFacts(history.get(0)));
        var result = new LinkedHashMap<>(CatalogManifest.map(presentation.handle("catalog.overview", fields)));
        result.put("today", today.toString()); result.put("datasets", datasets);
        return result;
    }
}
