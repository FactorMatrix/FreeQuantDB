package org.freequantdb.runtime;

import java.time.LocalDate;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.freequantdb.modules.catalog.model.CatalogLocation;
import org.freequantdb.modules.catalog.model.CatalogManifest;

/**
 * Catalog overview, browsing, dataset registration, source synchronization, verification, and
 * local package deletion orchestration extracted from {@link ResidentWorkbench}.
 */
@SuppressWarnings("unchecked")
final class WorkbenchCatalogOps {
    private final LocalRuntime.Root root;
    private final ForegroundTransfer.Engine engine;
    private final ResidentWorkbench.Services services;
    private final Supplier<Map<String, Object>> baseRequest;
    private final Supplier<Map<String, Object>> contextSupplier;
    private final Supplier<Map<String, Object>> runtimeViewSupplier;
    private final java.util.function.Function<Boolean, Map<String, Object>> activitySupplier;

    WorkbenchCatalogOps(
            LocalRuntime.Root root,
            ForegroundTransfer.Engine engine,
            ResidentWorkbench.Services services,
            Supplier<Map<String, Object>> baseRequest,
            Supplier<Map<String, Object>> contextSupplier,
            Supplier<Map<String, Object>> runtimeViewSupplier,
            java.util.function.Function<Boolean, Map<String, Object>> activitySupplier) {
        this.root = root;
        this.engine = engine;
        this.services = services;
        this.baseRequest = baseRequest;
        this.contextSupplier = contextSupplier;
        this.runtimeViewSupplier = runtimeViewSupplier;
        this.activitySupplier = activitySupplier;
    }

    private Map<String, Object> request(Map<String, Object> body) {
        var args = baseRequest.get();
        args.put("body", body);
        return args;
    }

    Object overview(boolean summary, boolean activity, boolean includeRuntime, String generation) {
        var args = baseRequest.get();
        args.put("readonly", true);
        args.put("history", true);
        args.put("activity", false);
        Map<String, Object> snapshot = services.overviewSnapshot().overviewRead(args);
        var status = new LinkedHashMap<>((Map<String, Object>) snapshot.get("status"));
        var data = (Map<String, Object>) snapshot.get("summary");
        if (!summary) {
            if (activity) status.put("activity", activitySupplier.apply(true));
            if (data != null && !Objects.equals(generation, status.get("generation"))) status.put("summary", data);
            return status;
        }
        var result = new LinkedHashMap<>(data == null ? services.workbenchViews().emptySummary(LocalDate.now()) : data);
        if (includeRuntime) result.put("runtime", runtimeViewSupplier.get());
        else status.put("activity", activitySupplier.apply(true));
        result.put("snapshot", status);
        return result;
    }

    Object overviewRefresh(Map<String, Object> body) {
        var args = request(body);
        args.put("force", true);
        args.put("adopt", true);
        args.put("history", true);
        args.put("readonly", true);
        args.put("activity", false);
        args.put("_session_supplier", (Supplier<String>) engine::activeSession);
        args.put("_on_inventory_mutated", (Runnable) () -> {
            synchronized (engine) {
                engine.rescan = true;
            }
            engine.inventoryChanged();
        });
        args.put("_on_authorize", (Consumer<List<String>>) ids -> {
            if (ids != null && !ids.isEmpty()) {
                synchronized (engine) {
                    engine.authorize(ids, true);
                }
            }
        });
        return services.overviewSnapshot().overviewStatus(args);
    }

    Object packageDetails(String path) {
        var args = baseRequest.get();
        args.put("readonly", true);
        args.put("path", path);
        return services.asyncOperations().await(services.catalogInspection().workbenchPackage(args)).get("value");
    }

    Object browse(Map<String, Object> params) {
        var args = baseRequest.get();
        args.put("readonly", true);
        args.put("scope", CatalogManifest.requireScope(params));
        var filters = new HashMap<>(params);
        filters.put("start", params.get("start_date"));
        filters.put("end", params.get("end_date"));
        filters.putIfAbsent("offset", 0);
        filters.putIfAbsent("limit", 40);
        args.put("filters", filters);
        return services.asyncOperations().await(services.catalogInspection().scopeBrowse(args)).get("value");
    }

    Object register(Map<String, Object> body) {
        if (body.get("frequencies") instanceof List<?> && body.get("market_contract") == null) {
            throw new IllegalArgumentException("Register each dataset per canonical scope without legacy frequencies");
        }
        String rawScope = body.get("scope") instanceof String s && !s.isBlank()
                ? s : (body.get("id") instanceof String id && !id.isBlank() ? id : null);
        String scope = CatalogManifest.validateScope(rawScope);
        Object rawFields = body.get("fields");
        Collection<?> fieldNames;
        if (rawFields instanceof Map<?, ?> map && !map.isEmpty()) fieldNames = map.keySet();
        else if (rawFields instanceof List<?> list && !list.isEmpty()) fieldNames = list;
        else throw new IllegalArgumentException("Invalid dataset descriptor: fields must be non-empty");
        if (body.get("primary_key") instanceof List<?> keys && !keys.isEmpty() && !fieldNames.containsAll(keys))
            throw new IllegalArgumentException("Invalid dataset descriptor: primary_key columns must exist in fields");
        var schema = new LinkedHashMap<>(body);
        schema.put("id", scope);
        schema.put("scope", scope);
        services.registryStorage().registryRegister(root.databaseArgs(Map.of("id", scope, "body", schema)));
        return services.registryStorage().registryDataset(root.databaseArgs(Map.of("id", scope)));
    }

    Object plan(Map<String, Object> body) {
        return services.asyncOperations().await(services.packagePlans().catalogPlan(request(body))).get("value");
    }

    Object catalogRefresh(Map<String, Object> body) {
        var result = root.refresh(body.get("source"));
        engine.inventoryChanged();
        return result;
    }

    Object catalogImport(Map<String, Object> body) {
        var args = request(body);
        args.put("source", body.get("source"));
        args.put("relative", body.get("relative"));
        var result = services.asyncOperations().await(services.catalogEdits().catalogImportFiles(args)).get("value");
        engine.inventoryChanged();
        return result;
    }

    Object verifyHash(String path) {
        var args = baseRequest.get();
        args.put("path", path);
        return services.asyncOperations().await(services.catalogPackageHash().verifyHash(args)).get("value");
    }

    Object inspect(Map<String, Object> body, boolean single) {
        var args = request(body);
        args.put("path", body.get("catalog_path"));
        args.put("deep", single || Boolean.TRUE.equals(body.get("deep")));
        var report = (Map<?, ?>) services.asyncOperations().await(services.catalogInspection().inspectFiles(args)).get("value");
        if (!single) return report;
        if (!(report.get("packages") instanceof List<?> packages) || packages.size() != 1)
            throw new IllegalArgumentException("Expected a visible package");
        return packages.get(0);
    }

    Object removeLocal(Map<String, Object> body, boolean preview) {
        var args = request(body);
        args.put("scope", body.get("scope"));
        args.put("ids", body.get("ids"));
        var removal = services.localPackageRemoval();
        if (preview) return services.asyncOperations().await(removal.previewPackages(args));
        synchronized (engine) {
            args.putAll(contextSupplier.get());
            try {
                return services.asyncOperations().await(removal.deletePackages(args));
            } finally {
                engine.rescan = true;
                engine.inventoryChanged();
            }
        }
    }

    Object source(Map<String, Object> body) {
        var args = request(body);
        args.put("source", body.get("source"));
        args.put("activate", true);
        var result = services.asyncOperations().await(services.catalogSources().catalogRefresh(args)).get("value");
        engine.inventoryChanged();
        return result;
    }

    Object editSource(Map<String, Object> body, boolean remove) {
        var args = request(body);
        for (String key : List.of("source", "previous", "make_default"))
            if (body.containsKey(key)) args.put(key, body.get(key));
        return (remove
                ? services.asyncOperations().await(services.catalogSources().removeSource(args))
                : services.asyncOperations().await(services.catalogSources().saveSource(args))).get("value");
    }

    Object catalogSourceTest(Map<String, Object> body) {
        return services.asyncOperations().await(services.catalogMirrorSync().testMirror(Map.of(
                "root", root.path(),
                "base", CatalogLocation.root((String) body.get("source"))))).get("value");
    }

    Object catalogDescribe(Map<String, Object> body) {
        var request = new LinkedHashMap<String, Object>();
        request.put("root", root.path());
        request.put("path", body.get("catalog_path"));
        request.put("source", body.get("input_path"));
        request.put("creator", "FreeQuantDB");
        if (body.get("row_date_order") != null) request.put("row_date_order", body.get("row_date_order"));
        if (body.get("daily_rows") != null) request.put("daily_rows", body.get("daily_rows"));
        var result = services.asyncOperations().await(services.authoredPackage().publicationDescribe(request)).get("value");
        engine.inventoryChanged();
        return result;
    }
}
