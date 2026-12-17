package org.freequantdb.core.mcp;

import org.freequantdb.core.runtime.LocalRuntime;
import org.freequantdb.core.runtime.TransferWait;
import org.freequantdb.core.runtime.ForegroundTransfer;
import org.freequantdb.core.runtime.LocalRuntime.Root;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.LocalDate;
import java.util.*;

@Service
@SuppressWarnings("unchecked")
final class McpTools {
    private final LocalRuntime runtime;

    private final TransferWait waits;

    private final ForegroundTransfer foreground;

    McpTools(LocalRuntime runtime, TransferWait waits, ForegroundTransfer foreground) {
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
            case "dataset_schema" -> {
                String id = runtime.call("sdk.schema_id", Map.of("root",root.path(), "dataset",args.get("dataset")));
                yield runtime.await("sdk.schema", Map.of("root",root.path(),"dataset",id)).get("value");
            }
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
            List<Map<String,Object>> datasets = root.storage("registry.datasets",Map.of());
            value.put("datasets", datasets.stream().map(d -> d.get("id")).toList());
            List<?> entries = root.storage("inventory.entries",Map.of("latest",true));
            value.put("active_entries_count",entries.size());
        }
        return value;
    }

    private Object datasets(Root root) {
        List<Map<String,Object>> datasets = root.storage("registry.datasets",Map.of());
        return Map.of("data_dir",root.path(),"datasets",datasets.stream().map(row -> {
            var descriptor = new LinkedHashMap<String,Object>();
            for (String key : List.of("id","frequencies","time_column","description"))
                descriptor.put(key,row.get(key));
            return descriptor;
        }).toList());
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
        var scan = (Map<String,Object>) runtime.await("catalog.scan_files",Map.of(
                "root",root.path(),"readonly",true,"primary",root.primary())).get("value");
        var packages = (List<?>) scan.get("packages");
        var criteria = new HashMap<String,Object>();
        criteria.put("packages",packages);
        criteria.put("dataset",args.get("dataset"));
        criteria.put("frequency",args.get("frequency"));
        criteria.put("first",day(args.get("start_date")));
        criteria.put("last",day(args.get("end_date")));
        List<Integer> selected = runtime.call("catalog.entries",criteria);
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
        runtime.call("sdk.options",options);
        options.put("root",root.path());
        options.put("start",day(args.get("start")));
        options.put("end",day(args.get("end")));
        Map<String,Object> request = runtime.call("sdk.resolve_request",options);
        options.putAll(request);
        options.put("start_date", request.get("start"));
        options.put("end_date", request.get("end"));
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
        var result = runtime.await(load ? "sdk.records" : "sdk.download", options);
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
                var payload = new LinkedHashMap<>(request);
                payload.put("require_complete",strict);
                transfer = root.exchange(endpoint, "/api/action/sdk_download",payload);
                if (!background) transfer.putAll(waits.waitFor(root,(List<?>)transfer.get("task_ids"),timeout,System.nanoTime()));
            }
            var ids = (List<?>) transfer.get("task_ids");
            if (!ids.isEmpty() && "complete".equals(transfer.get("status"))) {
                Map<String,Object> policy = runtime.call("sdk.plan_policy", Map.of("plan",transfer.get("plan"),"auto",true));
                transfer.put("status",policy.get("status"));
            }
            if (!load) return transfer;
            var facts = new LinkedHashMap<>(transfer);
            facts.put("hasTasks",!ids.isEmpty());
            facts.put("ids",ids);
            facts.put("reading",true);
            facts.put("scope", request.get("dataset") + "/" + request.get("frequency"));
            options.put("transfer",facts);
            options.put("completedPlan",transfer.get("plan"));
            result = runtime.await("sdk.records",options);
        }
        if (result.containsKey("error")) throw new IllegalArgumentException((String) result.get("error"));
        if (!load) return result.get("value");
        var records = (List<?>)result.get("records");
        long total = ((Number) result.get("total_rows")).longValue();
        return Map.of("dataset",dataset,"columns",result.get("projection"),"dtypes",result.get("dtypes"),
                "total_rows",total,"returned_rows",records.size(),"truncated",total > records.size(),"rows",records);
    }
}
