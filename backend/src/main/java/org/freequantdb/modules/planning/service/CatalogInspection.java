package org.freequantdb.modules.planning.service;

import org.freequantdb.modules.catalog.service.CatalogPresentation;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.catalog.service.PackageCatalog;
import org.freequantdb.modules.storage.service.LocalCatalogScan;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.execution.ExecutionConfig;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.modules.download.service.DownloadManagement;
import org.freequantdb.modules.transfer.service.RedundantArchiveCleanup;
import org.freequantdb.modules.transfer.service.TransferWorker;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.CatalogEvidence;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.download.api.DownloadTaskApi;
import org.freequantdb.modules.catalog.service.CoverageService;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.api.InventoryReadApi;
import org.freequantdb.modules.storage.service.LocalArchiveAggregator;
import org.freequantdb.modules.storage.service.LocalPackageAdoption;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import org.springframework.stereotype.Service;

import static org.freequantdb.modules.catalog.service.CatalogPresentation.object;
import static org.freequantdb.modules.catalog.service.CatalogPresentation.objects;

/** Join published packages with local inventory and the worker's authorized transfer session in one JVM. */
@Service
public class CatalogInspection {
    private final java.util.concurrent.ExecutorService queryWorkers = java.util.concurrent.Executors.newFixedThreadPool(2);
    @jakarta.annotation.PreDestroy void stopQueries() { queryWorkers.shutdownNow(); }

    private final LocalCatalogScan scanner;
    private final InventoryReadApi inventory;
    private final TransferWorker transfers;
    private final DownloadTaskApi tasks;
    private final AsyncOperations jobs;
    private final CoverageService coverage;
    private final CatalogPresentation presentation;
    private final LocalCatalogFiles files;
    private final org.freequantdb.modules.query.service.WorkbenchQueries queries;
    private final LocalPackageAdoption adoption;
    private final LocalArchiveAggregator aggregator;
    private final RedundantArchiveCleanup redundantCleanup;

    public CatalogInspection(LocalCatalogScan scanner, InventoryReadApi inventory, TransferWorker transfers,
                             DownloadTaskApi tasks, AsyncOperations jobs, CoverageService coverage, CatalogPresentation presentation,
                             LocalCatalogFiles files, org.freequantdb.modules.query.service.WorkbenchQueries queries,
                             LocalPackageAdoption adoption, LocalArchiveAggregator aggregator,
                             RedundantArchiveCleanup redundantCleanup) {
        this.scanner = scanner;
        this.inventory = inventory;
        this.transfers = transfers;
        this.tasks = tasks;
        this.jobs = jobs;
        this.coverage = coverage;
        this.presentation = presentation;
        this.files = files;
        this.queries = queries;
        this.adoption = adoption;
        this.aggregator = aggregator;
        this.redundantCleanup = redundantCleanup;
    }

    private final Map<String,WorkbenchScopeCache> workspaces = new LinkedHashMap<>(8, .75f, true);
    private synchronized WorkbenchScopeCache workspace(Map<String,Object> args) {
        if (!(args.get("workspace") instanceof String id)) return null;
        var cache = workspaces.computeIfAbsent(id, unused -> new WorkbenchScopeCache());
        if (workspaces.size() > 16) workspaces.remove(workspaces.keySet().iterator().next());
        return cache;
    }

    @FunctionalInterface
    private interface Read {
        Map<String,Object> execute() throws IOException;

        default Map<String,Object> run() {
            try { return execute(); }
            catch (IOException failure) { throw new UncheckedIOException(failure); }
        }
    }

    private CompletableFuture<Map<String,Object>> read(Read read) {
        return jobs.submit(read::run);
    }

    private CompletableFuture<Map<String,Object>> query(Read read) {
        return jobs.submit(queryWorkers, read::run);
    }

    public CompletableFuture<Map<String,Object>> inspectFiles(Map<String,Object> args) {
        return read(() -> Map.of("value", inspect(args)));
    }

    public CompletableFuture<Map<String,Object>> scopeBrowse(Map<String,Object> args) {
        return read(() -> Map.of("value", browse(scope(args, workspace(args)), args)));
    }

    void invalidateScopes(Map<String,Object> args) {
        var cache = workspace(args);
        if (cache != null) cache.invalidate();
    }

    public CompletableFuture<Map<String,Object>> workbenchDataset(Map<String,Object> args) {
        return read(() -> {
            var item = scope(args, workspace(args));
            return Map.of("value", queries.dataset((String)args.get("root"), Path.of(database(args)),
                    item.index(), item.packages(), object(item.catalog().summary(), "stats")));
        });
    }

    @SdkOperation("workbench.instruments")
    public CompletableFuture<Map<String,Object>> workbenchInstruments(Map<String,Object> args) {
        return query(() -> {
            // An instrument list must reflect current file evidence, even during a cached overview.
            var item = scope(args, null);
            return queries.instruments((String)args.get("root"), Path.of(database(args)), item.index(), item.packages());
        });
    }

    public CompletableFuture<Map<String,Object>> workbenchPackage(Map<String,Object> args) {
        return read(() -> {
            var inspected = inspect(args);
            project(inspected, args);
            var row = objects(inspected,"packages").stream().filter(p -> Objects.equals(p.get("path"),args.get("path")))
                    .findFirst().orElseThrow(() -> new IllegalArgumentException("当前目录中没有数据包 " + args.get("path")));
            var index = objects(inspected,"datasets").stream().filter(i -> Objects.equals(row.get("scope"),i.get("scope")))
                    .findFirst().orElseThrow();
            return Map.of("value",queries.pack((String)args.get("root"),Path.of(database(args)),index,row));
        });
    }

    @SdkOperation("workbench.query")
    public CompletableFuture<Map<String,Object>> workbenchQuery(Map<String,Object> args) {
        return query(() -> {
            String root = (String)args.get("root");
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
        });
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

    public Map<String, Object> activeAdoptionProgress() {
        var progress = adoption == null ? null : adoption.activeProgress();
        return progress == null ? null : progress.toMap();
    }

    @SuppressWarnings("unchecked")
    public Map<String,Object> buildOverview(Map<String,Object> args) throws IOException {
        java.util.function.Consumer<Map<String, Object>> onProgress =
                args.get("_progress_consumer") instanceof java.util.function.Consumer<?> c
                        ? (java.util.function.Consumer<Map<String, Object>>) c
                        : null;
        Map<String, Object> aggregationSummary = null;
        if (Boolean.TRUE.equals(args.get("adopt")) && adoption != null) {
            Path rootPath = Path.of((String) args.get("root"));
            Map<?, ?> body = args.get("body") instanceof Map<?, ?> m ? m : Map.of();
            var scopeFilters = parseScopes(body);
            Set<String> granularities = parseGranularities(body);
            ExecutionConfig exec = args.get("execution_config") instanceof ExecutionConfig cfg ? cfg : null;
            var adopted = adoption.adoptScopes(rootPath, null, scopeFilters, granularities, exec,
                    onProgress == null ? null : p -> onProgress.accept(p.toMap()));
            boolean mutated = adopted.changed();
            int cleanedChildren = 0;
            List<String> fallbackTaskIds = List.of();
            String singleScopeFilter = scopeFilters.size() == 1 ? scopeFilters.get(0) : null;
            boolean singleScope = singleScopeFilter != null && files.hasIndex(rootPath, singleScopeFilter, (String) args.get("primary"));
            boolean runAggregation = aggregator != null
                    && (scopeFilters.isEmpty() || singleScope)
                    && (granularities == null || granularities.contains("month") || granularities.contains("year"));
            if (runAggregation) {
                if (onProgress != null) onProgress.accept(Map.of("phase", "aggregating"));
                var agg = singleScope
                        ? aggregator.aggregateScope(rootPath, singleScopeFilter, exec, onProgress)
                        : aggregator.aggregateAll(rootPath, exec, onProgress);
                if (agg.changed()) mutated = true;
                String sessionId = resolveSessionId(args);
                if (redundantCleanup != null) {
                    var parents = agg.activeParentEntries();
                    int removed = redundantCleanup.cleanupCoveredChildrenBatch(rootPath, sessionId, parents, onProgress);
                    if (removed > 0) {
                        cleanedChildren += removed;
                        mutated = true;
                    }
                }
                List<Map<String, Object>> fallback = agg.fallbackDescriptors();
                if (!fallback.isEmpty()) {
                    fallbackTaskIds = enqueueNonDuplicateFallbacks(rootPath, fallback);
                    if (!fallbackTaskIds.isEmpty()) {
                        if (args.get("_on_authorize") instanceof java.util.function.Consumer<?> consumer) {
                            ((java.util.function.Consumer<List<String>>) consumer).accept(fallbackTaskIds);
                        }
                        mutated = true;
                    }
                }
                var summaryMap = new LinkedHashMap<>(agg.toSummaryMap());
                summaryMap.put("cleaned_children", cleanedChildren);
                summaryMap.put("fallback_task_ids", fallbackTaskIds);
                aggregationSummary = summaryMap;
            }
            if (mutated && args.get("_on_inventory_mutated") instanceof Runnable callback) {
                callback.run();
            }
        }
        if (onProgress != null) onProgress.accept(Map.of("phase", "scanning"));
        var cache = workspace(args);
        long version = cache == null ? 0 : cache.generation();
        var inspected = inspect(args);
        project(inspected, args);
        var result = summary(inspected, args, cache, version);
        if (aggregationSummary != null) {
            result.put("aggregation", aggregationSummary);
        }
        return result;
    }

    private static List<String> parseScopes(Map<?, ?> body) {
        var out = new LinkedHashSet<String>();
        if (body.get("scopes") instanceof List<?> list) {
            for (Object item : list) {
                if (item instanceof String s && !s.isBlank()) out.add(s.trim());
            }
        }
        if (out.isEmpty() && body.get("scope") instanceof String s && !s.isBlank()) {
            out.add(s.trim());
        }
        return List.copyOf(out);
    }

    private static Set<String> parseGranularities(Map<?, ?> body) {
        var allowed = Set.of("day", "month", "year", "other");
        var out = new LinkedHashSet<String>();
        if (body.get("granularities") instanceof List<?> list) {
            for (Object item : list) {
                if (item instanceof String s && allowed.contains(s.trim())) {
                    out.add(s.trim());
                }
            }
        } else if (body.get("granularity") instanceof String s && allowed.contains(s.trim())) {
            out.add(s.trim());
        }
        return out.isEmpty() || out.size() == allowed.size() ? null : out;
    }

    private static String resolveSessionId(Map<String, Object> args) {
        if (args.get("_session_supplier") instanceof java.util.function.Supplier<?> supplier) {
            Object live = supplier.get();
            if (live instanceof String s && !s.isBlank()) return s;
        }
        return args.get("session") instanceof String s && !s.isBlank() ? s : null;
    }

    @SuppressWarnings("unchecked")
    private List<String> enqueueNonDuplicateFallbacks(Path rootPath, List<Map<String, Object>> fallback)
            throws IOException {
        Path realRoot = rootPath.toRealPath();
        String db = LocalFileEvidence.checked(realRoot, ".state/state/index.sqlite3").toString();
        var busyStates = new HashSet<String>(DownloadManagement.workStates());
        busyStates.add("validating");
        busyStates.add("moving");
        var activeIds = new HashSet<String>();
        for (var task : (List<Map<String, Object>>) tasks.taskList(Map.of("path", db))) {
            if (busyStates.contains(task.get("status")) && task.get("id") instanceof String id) {
                activeIds.add(id);
            }
        }
        var fresh = new ArrayList<Map<String, Object>>();
        for (var pkg : fallback) {
            String id = pkg.get("info_hash") instanceof String s ? s : null;
            if (id != null && !activeIds.contains(id)) {
                fresh.add(pkg);
                activeIds.add(id);
            }
        }
        if (fresh.isEmpty()) return List.of();
        return tasks.enqueuePackages(new WorkerRoot(realRoot), db, fresh, false);
    }

    @SuppressWarnings("unchecked")
    public Map<String,Object> inspect(Map<String,Object> args) throws IOException {
        var options = new HashMap<>(args);
        options.remove("_session_supplier");
        options.remove("_on_inventory_mutated");
        options.remove("_on_authorize");
        options.put("include_file_stat", true);
        var result = new LinkedHashMap<>(scanner.scan(options));
        var packages = objects(result, "packages");
        var ids = packages.stream().map(p -> p.get("info_hash")).filter(Objects::nonNull).distinct().toList();
        String db = database(args);
        boolean history = Boolean.TRUE.equals(args.get("history"));
        List<Map<String,Object>> records = history || !ids.isEmpty()
                ? (List<Map<String,Object>>) (history ? tasks.taskOverview(Map.of("path", db, "ids", ids)) : tasks.taskByIds(Map.of("path", db, "ids", ids)))
                : List.of();
        var transferArgs = new HashMap<>(args);
        transferArgs.put("tasks", records);
        var views = records.isEmpty() ? records : (List<Map<String,Object>>)transfers.downloadsTaskViews(transferArgs);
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
            selected.put("scope", CatalogManifest.requireScope(indexes.get(0)));
        }
        var active = (Map<String,List<?>>) inventory.inventoryActiveFiles(selected);
        var rows = new ArrayList<Map<String,Object>>(packages.size());
        for (var pack : packages) {
            var row = new LinkedHashMap<>(pack);
            var stat = row.remove("_file_stat");
            row.put("task", byId.get(row.get("info_hash")));
            var previous = active.get(row.get("file"));
            boolean same = previous != null && previous.size() == 3 && stat instanceof List<?> stamp && stamp.size() == 2
                    && CatalogPresentation.number(object(row, "observed"), "rows") > 0
                    && sameNumber(stamp.get(0), previous.get(1))
                    && LocalFileEvidence.sameMtimeValues(stamp.get(1), previous.get(2));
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
                CatalogManifest.map(inventory.inventoryByHash(Map.of("path", database(args), "ids", old)));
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
        var result = new LinkedHashMap<>(CatalogManifest.map(presentation.catalogOverview(fields)));
        result.put("today", today.toString()); result.put("datasets", datasets);
        return result;
    }
}
