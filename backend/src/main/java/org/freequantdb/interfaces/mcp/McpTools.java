package org.freequantdb.interfaces.mcp;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.modules.catalog.service.CatalogSelection;
import org.freequantdb.modules.catalog.service.DatasetSchemaService;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;
import org.freequantdb.modules.workbench.service.LocalCatalogScan;
import org.freequantdb.modules.query.service.SdkAliases;
import org.freequantdb.modules.query.service.SdkMarket;
import org.freequantdb.modules.query.dto.SdkRequests;

import org.freequantdb.runtime.LocalRuntime.Root;
import org.freequantdb.runtime.ForegroundTransfer;
import org.freequantdb.runtime.LocalRuntime;
import org.freequantdb.runtime.TransferWait;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.LocalDate;
import java.util.*;

@Service
@SuppressWarnings("unchecked")
final class McpTools {
    private final AsyncOperations asyncOperations;
    private final CatalogSelection catalogSelection;
    private final DatasetSchemaService datasetSchemaService;
    private final InventoryQueryStorage inventoryQueryStorage;
    private final LocalCatalogScan localCatalogScan;
    private final SdkAliases sdkAliases;
    private final SdkMarket sdkMarket;
    private final SdkRequests sdkRequests;

    private final LocalRuntime runtime;

    private final TransferWait waits;

    private final ForegroundTransfer foreground;

    McpTools(LocalRuntime runtime, TransferWait waits, ForegroundTransfer foreground,
            AsyncOperations asyncOperations,
            CatalogSelection catalogSelection,
            DatasetSchemaService datasetSchemaService,
            InventoryQueryStorage inventoryQueryStorage,
            LocalCatalogScan localCatalogScan,
            SdkAliases sdkAliases,
            SdkMarket sdkMarket,
            SdkRequests sdkRequests) {
        this.asyncOperations = asyncOperations;
        this.catalogSelection = catalogSelection;
        this.datasetSchemaService = datasetSchemaService;
        this.inventoryQueryStorage = inventoryQueryStorage;
        this.localCatalogScan = localCatalogScan;
        this.sdkAliases = sdkAliases;
        this.sdkMarket = sdkMarket;
        this.sdkRequests = sdkRequests;
        this.foreground = foreground;
        this.runtime = runtime;
        this.waits = waits;
    }

    static final class OwnerRequired extends RuntimeException {
        OwnerRequired(String root) { super(root); }
    }

    Object execute(String name, Map<String,Object> args, String defaultDir, Map<String,Object> selection) throws IOException, InterruptedException {
        Object directory = args.getOrDefault("data_dir", defaultDir);
        if (directory != null && (!(directory instanceof String path) || path.isBlank()))
            throw new IllegalArgumentException("data_dir must be a non-empty directory path");
        var root = runtime.open((String) directory, selection);
        return switch (name) {
            case "status" -> status(root);
            case "list_datasets" -> datasets(root);
            case "dataset_schema" -> datasetSchema(root, args);
            case "catalog_entries" -> entries(root, args);
            case "refresh_catalog" -> refresh(root, args);
            case "load_market_data", "download_market_data" -> market(root, args, name.equals("load_market_data"));
            default -> throw new IllegalArgumentException("Unknown tool");
        };
    }

    private Object status(Root root) throws IOException {
        var endpoint = root.endpoint();
        var value = new LinkedHashMap<String,Object>();
        value.put("data_dir",root.path());
        value.put("service_running",endpoint != null);
        if (endpoint != null) {
            Map<String,Object> data = root.exchange(endpoint, "/api/status", null);
            for (String field : List.of("provider","background_active","provision")) value.put(field,data.get(field));
            for (String key : List.of("datasets","tasks","transfers"))
                value.put(key + "_count", ((Collection<?>) data.getOrDefault(key,List.of())).size());
        } else {
            value.put("provider",false);
            value.put("provider_configured",root.settings().get("provider"));
            value.put("datasets", sdkMarket.available(root.path()).stream().map(SdkMarket.DatasetSummary::id).toList());
            List<?> entries = ((List<?>) inventoryQueryStorage.inventoryEntries(root.databaseArgs(Map.of("latest",true))));
            value.put("active_entries_count",entries.size());
        }
        return value;
    }

    private Object datasetSchema(Root root, Map<String, Object> args) {
        Object rawDataset = args.get("dataset");
        String id = ((String) sdkAliases.schemaId(Map.of("root", root.path(), "dataset", rawDataset)));
        Object raw = asyncOperations.await(sdkMarket.sdkSchema(Map.of("root", root.path(), "dataset", id))).get("value");
        if (!(raw instanceof Map<?, ?> base)) {
            return raw;
        }
        Map<String, Object> out = new LinkedHashMap<>();
        base.forEach((k, v) -> out.put(String.valueOf(k), v));
        // Resolve optional schema.json v1 + state.json v2 when a catalog scope is available.
        String scope = null;
        if (out.get("scope") instanceof String s && !s.isEmpty()) {
            scope = s;
        } else if (rawDataset instanceof String s && s.contains("/")) {
            scope = s;
        } else if (out.get("frequencies") instanceof List<?> freqs && !freqs.isEmpty() && id.split("/", -1).length == 3) {
            scope = id + "/" + freqs.get(0);
        }
        if (scope != null && !scope.isBlank()) {
            List<String> fieldNames = out.get("fields") instanceof Map<?, ?> fm
                    ? fm.keySet().stream().map(String::valueOf).toList()
                    : List.of();
            Map<String, String> physicalTypes = new LinkedHashMap<>();
            if (out.get("fields") instanceof Map<?, ?> fm) {
                fm.forEach((k, v) -> {
                    if (k != null && v instanceof String type) physicalTypes.put(String.valueOf(k), type);
                });
            }
            out.put("schema_definition", datasetSchemaService.resolve(
                    java.nio.file.Path.of(root.path()), scope, fieldNames, physicalTypes));
        }
        return out;
    }

    private Object datasets(Root root) throws IOException {
        return Map.of("data_dir",root.path(),"datasets",sdkMarket.available(root.path()));
    }

    private static int limit(Map<String,Object> args) {
        if (args.get("limit") == null) return 200;
        if (args.get("limit") instanceof Integer size && size >= 1 && size <= 5000) return size;
        throw new IllegalArgumentException("limit must be an integer between 1 and 5000");
    }

    private static String day(Object input) {
        return input == null ? null : LocalDate.parse(input.toString()).toString();
    }

    private Object entries(Root root, Map<String,Object> args) {
        int limit = limit(args);
        var scan = (Map<String,Object>) asyncOperations.await(localCatalogScan.scanFiles(Map.of(
                "root",root.path(),"readonly",true,"primary",root.primary()))).get("value");
        var packages = (List<?>) scan.get("packages");
        var criteria = new HashMap<String,Object>();
        criteria.put("packages",packages);
        criteria.put("dataset",args.get("dataset"));
        criteria.put("frequency",args.get("frequency"));
        criteria.put("first",day(args.get("start_date")));
        criteria.put("last",day(args.get("end_date")));
        List<Integer> selected = ((List<Integer>) catalogSelection.catalogEntries(criteria));
        return Map.of("data_dir",root.path(), "total_entries",selected.size(), "truncated",selected.size() > limit,
                "entries",selected.stream().limit(limit).map(packages::get).toList());
    }

    private Object refresh(Root root, Map<String,Object> args) throws IOException {
        String source = (String) args.get("source");
        var endpoint = root.endpoint();
        if (endpoint != null)
            return root.exchange(endpoint,"/api/action/catalog_refresh",source == null ? Map.of() : Map.of("source",source));
        try (var lock = root.lock()) { return root.refresh(source); }
    }

    private Object market(Root root, Map<String,Object> args, boolean load) throws IOException, InterruptedException {
        String dataset = (String)args.get("dataset");
        var options = new HashMap<String,Object>();
        options.put("dataset", dataset);
        options.put("auto", !load || Boolean.TRUE.equals(args.get("auto_download")));
        options.put("partial",args.getOrDefault("allow_partial",false));
        options.put("background",args.getOrDefault("background",false));
        if (args.get("timeout") != null) {
            if (!(args.get("timeout") instanceof Number)) throw new IllegalArgumentException("Invalid timeout");
            options.put("timeout",args.get("timeout").toString());
        }
        sdkRequests.sdkOptions(options);
        options.put("root",root.path());
        options.put("start",day(args.get("start")));
        options.put("end",day(args.get("end")));
        var request = sdkAliases.resolveRequest(options);
        options.put("dataset", request.dataset());
        options.put("frequency", request.frequency());
        options.put("start_date", request.start());
        options.put("end_date", request.end());
        options.put("primary",root.primary());
        options.put("instruments",args.get("instruments"));
        options.put("adjust",args.getOrDefault("adjust","none"));
        if (load) {
            options.put("fields",args.get("fields"));
            options.put("factos",args.get("factos"));
            options.put("startTime",args.get("start_time"));
            options.put("endTime",args.get("end_time"));
            options.put("limit",limit(args));
        }
        var result = (load ? asyncOperations.await(sdkMarket.sdkRecords(options)) : asyncOperations.await(sdkMarket.sdkDownload(options)));
        if (Boolean.TRUE.equals(result.get("fetch"))) {
            var endpoint = root.endpoint();
            boolean background = !load && Boolean.TRUE.equals(options.get("background"));
            boolean strict = Boolean.TRUE.equals(result.get("complete"));
            Number timeout = (Number)args.get("timeout");
            Map<String,Object> transfer;
            if (endpoint == null) {
                if (background) throw new OwnerRequired(root.path());
                transfer = foreground.download(root,options,strict,timeout);
            } else {
                var payload = new LinkedHashMap<String,Object>();
                payload.put("dataset", request.dataset());
                payload.put("frequency", request.frequency());
                payload.put("start", request.start());
                payload.put("end", request.end());
                payload.put("require_complete",strict);
                transfer = root.exchange(endpoint, "/api/action/sdk_download",payload);
            }
            transfer = waits.finish(root,transfer,timeout,background,System.nanoTime());
            if (!load) return transfer;
            options.put("transfer",transfer);
            result = asyncOperations.await(sdkMarket.sdkRecords(options));
        }
        if (result.containsKey("error")) throw new IllegalArgumentException((String) result.get("error"));
        if (!load) return result.get("value");
        var records = (List<?>)result.get("records");
        long total = ((Number) result.get("total_rows")).longValue();
        return Map.of("dataset",dataset,"columns",result.get("projection"),"dtypes",result.get("dtypes"),
                "total_rows",total,"returned_rows",records.size(),"truncated",total > records.size(),"rows",records);
    }
}
