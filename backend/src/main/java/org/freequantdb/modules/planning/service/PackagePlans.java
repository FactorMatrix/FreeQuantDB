package org.freequantdb.modules.planning.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.modules.query.service.LocalRangePlan;
import org.freequantdb.modules.query.vo.MarketRegistryView;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.execution.ExecutionConfig;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.modules.catalog.model.CatalogLocation;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.service.CatalogEnrollment;
import org.freequantdb.modules.catalog.service.CatalogSources;
import org.freequantdb.modules.catalog.service.CatalogTransactions;
import org.freequantdb.modules.catalog.service.DatasetManagement;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.download.model.MagnetEntries;
import org.freequantdb.modules.catalog.service.ScopeBounds;
import org.freequantdb.modules.download.api.DownloadTaskApi;
import org.freequantdb.modules.download.service.DownloadManagement;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;
import org.freequantdb.modules.storage.service.LocalArchiveAggregator;
import org.freequantdb.modules.transfer.service.RedundantArchiveCleanup;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Path;
import java.util.*;

/** One catalog snapshot and selection policy for subscription, HTTP and CLI download plans. */
@Service
@SuppressWarnings("unchecked")
public final class PackagePlans {
    private final DatasetManagement datasets;
    private final CatalogEnrollment enrollment;
    private final CatalogSources sources;
    private final DownloadManagement downloads;
    private final DatasetRegistryApi registry;
    private final DownloadTaskApi tasks;
    private final LocalRangePlan ranges;
    private final MarketRegistryView contracts;
    private final CatalogTransactions transactions;
    private final CatalogInspection inspection;
    private final LocalCatalogFiles files;
    private final AsyncOperations jobs;
    private final LocalArchiveAggregator aggregator;
    private final RedundantArchiveCleanup redundantCleanup;

    public PackagePlans(CatalogSources sources, DatasetManagement datasets, CatalogEnrollment enrollment, DownloadManagement downloads,
                        DatasetRegistryApi registry, DownloadTaskApi tasks, LocalRangePlan ranges, MarketRegistryView contracts,
                        CatalogInspection inspection, CatalogTransactions transactions, LocalCatalogFiles files, AsyncOperations jobs,
                        LocalArchiveAggregator aggregator, RedundantArchiveCleanup redundantCleanup) {
        this.sources = sources;
        this.datasets = datasets;
        this.enrollment = enrollment;
        this.downloads = downloads;
        this.registry = registry;
        this.tasks = tasks;
        this.ranges = ranges;
        this.contracts = contracts;
        this.transactions = transactions;
        this.inspection = inspection;
        this.files = files;
        this.jobs = jobs;
        this.aggregator = aggregator;
        this.redundantCleanup = redundantCleanup;
    }

    public CompletableFuture<Map<String,Object>> sdkEnqueue(Map<String,Object> args) {
        return jobs.io(() -> {
            var context = context(args);
            return Map.of("value", enqueueRange(context.guard(), context.db(), args));
        });
    }

    public CompletableFuture<Map<String,Object>> catalogPlan(Map<String,Object> args) {
        return locked(args, context -> plan(context, context.body()));
    }

    public CompletableFuture<Map<String,Object>> catalogEnqueue(Map<String,Object> args) {
        return locked(args, this::enqueue);
    }

    public CompletableFuture<Map<String,Object>> downloadPackage(Map<String,Object> args) {
        return locked(args, this::download);
    }

    public CompletableFuture<Map<String,Object>> workbenchPlan(Map<String,Object> args) {
        return locked(args, context -> {
            var body = context.body();
            var offset = body.remove("offset");
            var limit = body.remove("limit");
            var plan = plan(context, body);
            return page(plan, (List<Map<String,Object>>)plan.get("items"), offset, limit);
        });
    }

    private record Context(WorkerRoot guard, String db, Map<String,Object> args) {
        Map<String,Object> body() { return new HashMap<>((Map<String,Object>)args.get("body")); }
        Map<String,Object> scan(String key, String value) {
            var scan = new HashMap<>(args);
            scan.put("readonly",true);
            scan.put(key,value);
            return scan;
        }
    }

    private static Context context(Map<String,Object> args) throws IOException {
        Path root = Path.of((String)args.get("root")).toRealPath();
        return new Context(new WorkerRoot(root), LocalFileEvidence.checked(root,".state/state/index.sqlite3").toString(),args);
    }

    @FunctionalInterface
    private interface Selection { Map<String,Object> apply(Context context) throws IOException; }

    private CompletableFuture<Map<String,Object>> locked(Map<String,Object> args, Selection selection) {
        return jobs.io(() -> {
            var context = context(args);
            // Keep inspection, recovery and SQLite enrollment on the same revision.
            try (var lock = transactions.lock(context.guard().checked())) {
                return Map.of("value", selection.apply(context));
            }
        });
    }

    record Candidates(Map<String,Object> index, List<Map<String,Object>> packages, Map<String,Object> states) {}

    Candidates candidates(String scope, ScopeBounds.Bounds bounds, Map<String,Object> snapshot, boolean availableOnly) {
        var indexes = (List<Map<String,Object>>)snapshot.getOrDefault("datasets",List.of());
        var index = indexes.stream().filter(row -> scope.equals(row.get("scope"))).findFirst().orElse(Map.of());
        var scoped = ((List<Map<String,Object>>)snapshot.get("packages")).stream().filter(row -> scope.equals(row.get("scope"))).toList();
        var positions = enrollment.scopeCandidates(bounds,index,scoped);
        var packages = positions.positions().stream().map(scoped::get)
                .filter(row -> !availableOnly || "available".equals(row.get("magnet_status"))).toList();
        return new Candidates(index,packages,positions.states());
    }

    DatasetManagement.Periods periods(Map<String,Object> body, ScopeBounds.Bounds bounds,
                                      List<Map<String,Object>> packages) {
        return datasets.select(body,bounds,packages);
    }

    private Map<String,Object> enqueueRange(WorkerRoot guard, String db, Map<String,Object> args) throws IOException {
        var body = (Map<String,Object>) args.get("body");
        if (!Set.of("scope","start","end","require_complete").containsAll(body.keySet()))
            throw new IllegalArgumentException("Unexpected download parameters");
        var request = new HashMap<>(body);
        String source = (String)args.getOrDefault("default_source", CatalogLocation.defaultSource());
        request.put("root",guard.checked().toString());
        request.put("primary",CatalogLocation.root(source));
        request.put("start_date",body.get("start"));
        request.put("end_date",body.get("end"));
        for (boolean refreshed = false; ; refreshed = true) {
            Object mirror;
            try (var lock = transactions.lock(guard.checked())) {
                request.put("refreshed",refreshed);
                var plan = ranges.transferPlan(request);
                if (plan instanceof LocalRangePlan.Ready ready) {
                    var filtered = aggregateBeforeDownload(
                            guard.checked(), sessionId(args), execConfig(args), ready.packages());
                    var ids = filtered.remaining().isEmpty()
                            ? List.<String>of()
                            : tasks.enqueuePackages(guard,db,filtered.remaining(),false);
                    Map<String,Object> finalPlan = ready.plan();
                    if (filtered.aggregatedCount() > 0
                            && ranges.transferPlan(request) instanceof LocalRangePlan.Ready updated) {
                        finalPlan = updated.plan();
                    }
                    var out = new LinkedHashMap<String,Object>();
                    out.put("task_ids",ids);
                    out.put("plan",finalPlan);
                    out.put("status",ids.isEmpty()
                            ? (filtered.aggregatedCount() > 0 ? "complete" : ready.status())
                            : "queued");
                    if (filtered.aggregatedCount() > 0) {
                        out.put("aggregated_count", filtered.aggregatedCount());
                    }
                    return out;
                }
                if (refreshed) throw new IllegalStateException("Catalog refresh did not converge");
                mirror = ((LocalRangePlan.Refresh)plan).source();
            }
            // Mirror installation takes the catalog lock itself. Replan against the installed snapshot.
            sources.refresh(guard,mirror,source,false);
        }
    }

    private Map<String,Object> download(Context context) throws IOException {
        var body = context.body();
        if (!(body.get("catalog_path") instanceof String path) || path.isBlank() || body.size()!=1)
            throw new IllegalArgumentException("Expected one catalog package path");
        var scan = context.scan("path",path);
        var packages = (List<Map<String,Object>>)inspection.inspect(scan).get("packages");
        if (packages.size()!=1) throw new IllegalArgumentException("No visible catalog package: " + path);
        var pack = packages.get(0);
        if (!"available".equals(pack.get("magnet_status")))
            throw new IllegalArgumentException("Package has no usable magnet link: " + path);
        var items = items(context.guard().checked(), context.db(), List.of(pack));
        return submit(context, items, true, "package", pack);
    }

    private Map<String,Object> plan(Context context, Map<String,Object> body) throws IOException {
        Path root = context.guard().checked();
        var allowed = Set.of("scope","start_date","end_date","year","month","granularity","allow_daily_fallback");
        if (!allowed.containsAll(body.keySet())) throw new IllegalArgumentException("Unexpected plan parameters");
        String scope = CatalogManifest.requireScope(body);
        body.put("scope", scope);
        var scan = context.scan("scope", scope);
        return preview(root, context.db(), body, inspection.inspect(scan));
    }

    private Map<String,Object> enqueue(Context context) throws IOException {
        var plan = plan(context, context.body());
        var items = (List<Map<String,Object>>)plan.get("items");
        boolean fallback = Boolean.TRUE.equals(plan.get("fallback_required"))
                && !Boolean.TRUE.equals(plan.get("daily_fallback_selected"))
                && !((Collection<?>)plan.get("available_granularities")).isEmpty();
        String empty = items.isEmpty() ? enrollment.emptyStatus((String)plan.get("start_date"),
                (String)plan.get("end_date"),((Map<?,?>)plan.get("period_states")).size()) : null;
        String status = datasets.enqueue((String)plan.get("publication_status"),fallback,items,empty);
        if (!"enqueue".equals(status)) return Map.of("plan",plan,"status",status,"task_ids",List.of());
        return submit(context, items, false, "plan", plan);
    }

    private Map<String,Object> submit(Context context, List<Map<String,Object>> items, boolean resume,
                                       String key, Map<String,Object> detail) throws IOException {
        Path root = context.guard().checked();
        String session = sessionId(context.args());
        ExecutionConfig exec = execConfig(context.args());
        int aggregatedCount = 0;
        var remaining = new ArrayList<Map<String,Object>>(items.size());
        for (var item : items) {
            String action = (String) item.get("action");
            var pack = item.get("package") instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
            if (pack != null && ("verify_or_download".equals(action) || "revision".equals(action))
                    && isParentArchive(pack) && pack.get("path") instanceof String path) {
                var outcome = aggregator.tryAggregatePackage(root, path, exec);
                if (outcome.status() == LocalArchiveAggregator.Status.AGGREGATED
                        || outcome.status() == LocalArchiveAggregator.Status.ALREADY_READY) {
                    redundantCleanup.cleanupCoveredChildren(root, session, outcome.entry());
                    if (outcome.status() == LocalArchiveAggregator.Status.AGGREGATED) {
                        aggregatedCount++;
                    }
                    continue;
                }
                if (outcome.status() == LocalArchiveAggregator.Status.FALLBACK_DOWNLOAD
                        || outcome.status() == LocalArchiveAggregator.Status.ERROR) {
                    java.util.logging.Logger.getLogger(PackagePlans.class.getName()).fine(
                            "Local aggregation fallback for " + path + ": " + outcome.status()
                                    + " (" + outcome.reason() + ")");
                }
            }
            remaining.add(item);
        }
        var ids = remaining.isEmpty() ? List.<String>of() : tasks.enqueueItems(context.guard(),context.db(),remaining,resume);
        var out = new LinkedHashMap<String,Object>();
        out.put(key, detail);
        out.put("task_ids", ids);
        out.put("status", ids.isEmpty() ? "complete" : "queued");
        if (aggregatedCount > 0) out.put("aggregated_count", aggregatedCount);
        return out;
    }

    private record FilteredPackages(List<Map<String,Object>> remaining, int aggregatedCount) {}

    private FilteredPackages aggregateBeforeDownload(
            Path root, String session, ExecutionConfig exec, List<Map<String,Object>> packages) throws IOException {
        if (packages == null || packages.isEmpty()) return new FilteredPackages(List.of(), 0);
        var remaining = new ArrayList<Map<String,Object>>(packages.size());
        int aggregatedCount = 0;
        for (var pack : packages) {
            if (isParentArchive(pack) && pack.get("path") instanceof String path) {
                var outcome = aggregator.tryAggregatePackage(root, path, exec);
                if (outcome.status() == LocalArchiveAggregator.Status.AGGREGATED
                        || outcome.status() == LocalArchiveAggregator.Status.ALREADY_READY) {
                    redundantCleanup.cleanupCoveredChildren(root, session, outcome.entry());
                    if (outcome.status() == LocalArchiveAggregator.Status.AGGREGATED) {
                        aggregatedCount++;
                    }
                    continue;
                }
            }
            remaining.add(pack);
        }
        return new FilteredPackages(remaining, aggregatedCount);
    }

    private static boolean isParentArchive(Map<String, Object> pack) {
        Object kind = pack.get("period_kind");
        if ("year".equals(kind) || "month".equals(kind)) return true;
        return pack.get("period") instanceof String p && (p.length() == 4 || p.length() == 6);
    }

    private static String sessionId(Map<String, Object> args) {
        return args.get("session") instanceof String s && !s.isBlank() ? s : null;
    }

    private static ExecutionConfig execConfig(Map<String, Object> args) {
        return args.get("execution_config") instanceof ExecutionConfig cfg ? cfg : null;
    }

    private List<Map<String,Object>> items(Path root, String db, List<Map<String,Object>> packages) throws IOException {
        var items = new ArrayList<Map<String,Object>>(packages.size());
        var entries = new ArrayList<Map<String,Object>>();
        // Do path checks before opening the SQLite snapshot, especially on network mounts.
        for (var pack : packages) {
            var item = new LinkedHashMap<String,Object>();
            var action = enrollment.catalogItem(pack);
            item.put("action",action);
            item.put("package",pack);
            item.put("local",pack.get("local_status"));
            if (!"no_magnet".equals(action)) {
                var entry = MagnetEntries.fromPackage(pack);
                LocalFileEvidence.checked(root,(String)entry.get("file"));
                entries.add(entry);
            }
            items.add(item);
        }
        var resolved = tasks.validateEntries(db, entries).iterator();
        for (var item : items)
            item.put("entry", "no_magnet".equals(item.get("action")) ? null : resolved.next());
        return items;
    }

    private Map<String,Object> preview(Path root, String db, Map<String,Object> body, Map<String,Object> snapshot)
            throws IOException {
        var bounds = ScopeBounds.resolve(body);
        String scope = CatalogManifest.requireScope(body);
        var candidates = candidates(scope,bounds,snapshot,false);
        var packages = candidates.packages();
        var selection = periods(body,bounds,packages);
        var selected = new ArrayList<Map<String,Object>>();
        for (int i : selection.positions()) selected.add(packages.get(i));
        var items = items(root, db, selected);
        var index = candidates.index();
        var contract = index.isEmpty() ? null : contracts.resolveScope(Path.of(db), scope, index);
        var kinds = new TreeSet<String>();
        packages.forEach(pkg -> kinds.add((String)pkg.get("period_kind")));
        var plan = new LinkedHashMap<String,Object>();
        plan.put("scope",scope);
        plan.put("start_date",bounds.first());
        plan.put("end_date",bounds.last());
        plan.put("items",items);
        plan.put("period_states",candidates.states());
        plan.put("provided_range",index.get("provided_range"));
        plan.put("expected_kind",selection.expected());
        plan.put("stale_packages",List.of());
        plan.putAll(enrollment.preview(bounds, candidates.states().size(), contract != null && !contract.calendar().isEmpty(),
                kinds, selection.fallback(), Boolean.TRUE.equals(body.get("allow_daily_fallback")), items));
        return plan;
    }

    private Map<String,Object> page(Map<String,Object> plan, List<Map<String,Object>> items, Object start, Object size) {
        int offset = start == null ? 0 : Math.max(0,Integer.parseInt(start.toString()));
        int limit = size == null ? 50 : Math.min(200, Math.max(1,Integer.parseInt(size.toString())));
        var view = new HashMap<>((Map<String,Object>)downloads.downloadsPlanView(Map.of(
                "actions",items.stream().map(item -> item.get("action")).toList(),
                "offset",Math.min(offset,items.size()),"limit",limit)));
        plan.put("items",items.subList((int)view.remove("from"),(int)view.remove("to")));
        plan.putAll(view);
        plan.put("offset",offset);
        plan.put("limit",limit);
        return plan;
    }
}
