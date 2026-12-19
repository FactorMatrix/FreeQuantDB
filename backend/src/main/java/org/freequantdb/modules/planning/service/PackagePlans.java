package org.freequantdb.modules.planning.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.modules.query.service.LocalRangePlan;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.modules.catalog.model.CatalogLocation;
import org.freequantdb.modules.catalog.service.CatalogEnrollment;
import org.freequantdb.modules.workbench.service.CatalogSources;
import org.freequantdb.modules.catalog.service.CatalogTransactions;
import org.freequantdb.modules.catalog.service.DatasetManagement;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.download.model.MagnetEntries;
import org.freequantdb.modules.catalog.service.ScopeBounds;
import org.freequantdb.modules.download.repository.TaskStorage;
import org.freequantdb.modules.download.service.DownloadManagement;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.repository.RegistryStorage;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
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
    private final RegistryStorage registry;
    private final TaskStorage tasks;
    private final LocalRangePlan ranges;
    private final CatalogTransactions transactions;
    private final CatalogInspection inspection;
    private final LocalCatalogFiles files;
    private final AsyncOperations jobs;

    public PackagePlans(CatalogSources sources, DatasetManagement datasets, CatalogEnrollment enrollment, DownloadManagement downloads,
                        RegistryStorage registry, TaskStorage tasks, LocalRangePlan ranges,
                        CatalogInspection inspection, CatalogTransactions transactions, LocalCatalogFiles files, AsyncOperations jobs) {
        this.sources = sources;
        this.datasets = datasets;
        this.enrollment = enrollment;
        this.downloads = downloads;
        this.registry = registry;
        this.tasks = tasks;
        this.ranges = ranges;
        this.transactions = transactions;
        this.inspection = inspection;
        this.files = files;
        this.jobs = jobs;
    }

    public CompletableFuture<Map<String,Object>> sdkEnqueue(Map<String,Object> args) {
        return packagePlans(Step.SDK_ENQUEUE, args);
    }

    public CompletableFuture<Map<String,Object>> catalogPlan(Map<String,Object> args) {
        return packagePlans(Step.PLAN, args);
    }

    public CompletableFuture<Map<String,Object>> catalogEnqueue(Map<String,Object> args) {
        return packagePlans(Step.ENQUEUE, args);
    }

    public CompletableFuture<Map<String,Object>> downloadPackage(Map<String,Object> args) {
        return packagePlans(Step.DOWNLOAD_PACKAGE, args);
    }

    public CompletableFuture<Map<String,Object>> workbenchPlan(Map<String,Object> args) {
        return packagePlans(Step.WORKBENCH_PLAN, args);
    }

    private enum Step {
        SDK_ENQUEUE, PLAN, ENQUEUE, DOWNLOAD_PACKAGE,
        WORKBENCH_PLAN
    }

    private CompletableFuture<Map<String,Object>> packagePlans(Step op, Map<String,Object> args) {
        return jobs.submit(() -> {
            try { return Map.of("value",execute(op,args)); }
            catch (IOException error) { throw new UncheckedIOException(error); }
        });
    }

    record Candidates(Map<String,Object> index, List<Map<String,Object>> packages, Map<String,Object> states) {}

    Candidates candidates(String scope, ScopeBounds.Bounds bounds, Map<String,Object> snapshot, boolean availableOnly) {
        var indexes = (List<Map<String,Object>>)snapshot.getOrDefault("datasets",List.of());
        var index = indexes.stream().filter(row -> scope.equals(row.get("scope"))).findFirst().orElse(Map.of());
        var scoped = ((List<Map<String,Object>>)snapshot.get("packages")).stream().filter(row -> scope.equals(row.get("scope"))).toList();
        var args = new HashMap<String,Object>();
        args.put("first",bounds.first()); args.put("last",bounds.last());
        args.put("provided",index.get("provided_range")); args.put("states",index.getOrDefault("period_states",Map.of()));
        args.put("packages",scoped);
        var positions = (Map<?,?>)enrollment.scopeCandidates(args);
        var packages = ((List<Integer>)positions.get("positions")).stream().map(scoped::get)
                .filter(row -> !availableOnly || "available".equals(row.get("magnet_status"))).toList();
        return new Candidates(index, packages, (Map<String,Object>)positions.get("states"));
    }

    Map<String,Object> periods(Map<String,Object> body, ScopeBounds.Bounds bounds, List<?> packages) {
        var args = new HashMap<>(body);
        args.put("packages",packages); args.put("start",bounds.first()); args.put("end",bounds.last());
        return (Map<String,Object>)datasets.datasetPlan(args);
    }

    private Map<String,Object> enqueueRange(WorkerRoot guard, String db, Map<String,Object> args) throws IOException {
        var body = (Map<String,Object>) args.get("body");
        if (!Set.of("dataset","frequency","start","end","require_complete").containsAll(body.keySet()))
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
                if (!plan.containsKey("refresh")) {
                    List<?> items = (List<?>)plan.get("items");
                    Object ids = items.isEmpty() ? List.of() : tasks.taskPackages(Map.of("root",guard.checked().toString(),"path",db,"items",items,"resume",false));
                    return Map.of("task_ids",ids,"plan",plan.get("plan"),"status",plan.get("status"));
                }
                if (refreshed) throw new IllegalStateException("Catalog refresh did not converge");
                mirror = plan.get("refresh");
            }
            // Mirror installation takes the catalog lock itself. Replan against the installed snapshot.
            sources.refresh(guard,mirror,source,false);
        }
    }

    private Map<String,Object> execute(Step op, Map<String,Object> args) throws IOException {
        Path root = Path.of((String)args.get("root")).toRealPath();
        var guard = new WorkerRoot(root);
        String db = LocalFileEvidence.checked(root,".state/state/index.sqlite3").toString();
        if (op == Step.SDK_ENQUEUE) return enqueueRange(guard,db,args);
        // Hold the same catalog lock across recovery, selection and SQLite enrollment.
        // Cache writes during inspection must not masquerade as a concurrent refresh.
        try (var lock = transactions.lock(root)) {
            return select(op,args,guard,db);
        }
    }

    private Map<String,Object> select(Step op, Map<String,Object> args, WorkerRoot guard, String db) throws IOException {
        Path root = guard.checked();
        var scan = new HashMap<>(args);
        scan.put("readonly",true);
        var body = new HashMap<>((Map<String,Object>)args.get("body"));
        boolean single = (op == Step.DOWNLOAD_PACKAGE);
        var result = new LinkedHashMap<String,Object>();
        List<Map<String,Object>> items;
        if (single) {
            if (!(body.get("catalog_path") instanceof String path) || path.isBlank() || body.size()!=1)
                throw new IllegalArgumentException("Expected one catalog package path");
            scan.put("path",path);
            var packages = (List<Map<String,Object>>)inspection.inspect(scan).get("packages");
            if (packages.size()!=1) throw new IllegalArgumentException("No visible catalog package: " + path);
            var pack = packages.get(0);
            if (!"available".equals(pack.get("magnet_status")))
                throw new IllegalArgumentException("Package has no usable magnet link: " + path);
            items = List.of(item(root,db,pack));
            result.put("package",pack);
        } else {
            boolean paged = (op == Step.WORKBENCH_PLAN);
            var offset = paged ? body.remove("offset") : null;
            var limit = paged ? body.remove("limit") : null;
            var allowed = Set.of("dataset","frequency","start_date","end_date","year","month","granularity","allow_daily_fallback");
            if (!allowed.containsAll(body.keySet())) throw new IllegalArgumentException("Unexpected plan parameters");
            if (body.get("dataset") == null || body.get("frequency") == null) {
                var index = files.queryIndex(root,(String)args.get("primary"),body);
                body.put("dataset",index.get("dataset"));
                body.put("frequency",index.get("frequency"));
            }
            scan.put("scope",body.get("dataset") + "/" + body.get("frequency"));
            var plan = preview(root,db,body,inspection.inspect(scan));
            items = (List<Map<String,Object>>)plan.get("items");
            if (paged) return page(plan,items,offset,limit);
            if (op == Step.PLAN) return plan;
            result.put("plan",plan);
            var policy = new HashMap<>(plan);
            policy.put("has_granularities", !((Collection<?>)plan.get("available_granularities")).isEmpty());
            if (items.isEmpty()) {
                policy.put("first",plan.get("start_date"));
                policy.put("last",plan.get("end_date"));
                policy.put("state_count",((Map<?,?>)plan.get("period_states")).size());
                policy.put("empty_status",enrollment.emptyStatus(policy));
            }
            String status = (String)datasets.datasetEnqueue(policy);
            if (!"enqueue".equals(status)) return Map.of("plan",plan,"status",status,"task_ids",List.of());
        }
        guard.checked();
        var ids = (List<?>)tasks.taskPackages(Map.of("root",root.toString(),
                "path",db,"items",items,"resume",single));
        result.put("task_ids",ids);
        result.put("status",ids.isEmpty() ? "complete" : "queued");
        return result;
    }

    private Map<String,Object> item(Path root, String db, Map<String,Object> pack) throws IOException {
        var item = new LinkedHashMap<String,Object>();
        var action = enrollment.catalogItem(pack);
        item.put("action",action);
        item.put("package",pack);
        item.put("local",pack.get("local_status"));
        item.put("entry",null);
        if (!"no_magnet".equals(action)) {
            var entry = MagnetEntries.fromPackage(pack);
            LocalFileEvidence.checked(root,(String)entry.get("file"));
            item.put("entry",tasks.inventoryValidate(Map.of("path",db,"entry",entry)));
        }
        return item;
    }

    private Map<String,Object> preview(Path root, String db, Map<String,Object> body, Map<String,Object> snapshot)
            throws IOException {
        var bounds = ScopeBounds.resolve(body);
        String dataset = (String)body.get("dataset"), frequency = (String)body.get("frequency");
        var candidates = candidates(dataset + "/" + frequency,bounds,snapshot,false);
        var packages = candidates.packages();
        var selection = periods(body,bounds,packages);
        var items = new ArrayList<Map<String,Object>>();
        var sizes = new ArrayList<Map<String,Object>>();
        for (int i : (List<Integer>)selection.get("positions")) {
            var item = item(root,db,packages.get(i));
            items.add(item);
            sizes.add(Map.of("action",item.get("action"),"size",item.get("entry") instanceof Map<?,?> e ? e.get("size") : 0));
        }
        var index = candidates.index();
        var schema = (Map<String,Object>)registry.registryDataset(Map.of("path",db,"id",dataset));
        var contract = index.isEmpty() ? null : ranges.contract(schema,frequency,index);
        var facts = new HashMap<String,Object>();
        facts.put("first",bounds.first());
        facts.put("last",bounds.last());
        facts.put("state_count",candidates.states().size());
        facts.put("calendar",contract!=null && !contract.calendar().isEmpty());
        facts.put("kinds",packages.stream().map(pkg -> pkg.get("period_kind")).distinct().toList());
        facts.put("fallback",selection.get("fallback"));
        facts.put("allow_fallback",body.get("allow_daily_fallback"));
        facts.put("items",sizes);
        var plan = new LinkedHashMap<String,Object>();
        plan.put("dataset",dataset);
        plan.put("frequency",frequency);
        plan.put("start_date",bounds.first());
        plan.put("end_date",bounds.last());
        plan.put("items",items);
        plan.put("period_states",candidates.states());
        plan.put("provided_range",index.get("provided_range"));
        plan.put("expected_kind",selection.get("expected"));
        plan.put("stale_packages",List.of());
        plan.putAll((Map<String,Object>)enrollment.catalogPreview(facts));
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
