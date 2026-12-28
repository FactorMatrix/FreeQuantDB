package org.freequantdb.modules.query.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.modules.market.service.MarketDefinitions;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.query.dto.SdkRequests;
import org.freequantdb.modules.query.vo.MarketRegistryView;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Path;
import java.util.*;

/** Validate, plan and read an SDK request; cross the worker boundary only when a transfer is necessary. */
@Service
@SuppressWarnings("unchecked")
public final class SdkMarket {
    private final DatasetRegistryApi registry;
    private final MarketRegistryView contracts;
    private final MarketDefinitions definitions;
    private final LocalCatalogFiles catalog;
    private final LocalRangePlan ranges;
    private final VerifiedMarketRead reader;
    private final DescriptorReadService descriptors;
    private final QuerySelection selection;
    private final AsyncOperations jobs;

    public SdkMarket(DatasetRegistryApi registry, MarketRegistryView contracts, MarketDefinitions definitions,
                     LocalCatalogFiles catalog, LocalRangePlan ranges, VerifiedMarketRead reader,
                     QuerySelection selection, AsyncOperations jobs, DescriptorReadService descriptors) {
        this.descriptors = descriptors;
        this.registry = registry;
        this.contracts = contracts;
        this.definitions = definitions;
        this.catalog = catalog;
        this.ranges = ranges;
        this.reader = reader;
        this.selection = selection;
        this.jobs = jobs;
    }

    public record DatasetSummary(String id, List<String> frequencies, String time_column, String description) {}

    @SdkOperation("sdk.datasets")
    public CompletableFuture<Map<String,Object>> sdkDatasets(Map<String,Object> args) {
        return jobs.io(() -> Map.of("value", available((String)args.get("root")).stream().map(DatasetSummary::id).toList()));
    }

    /** List published scopes alongside registered market schemas without registering external data as markets. */
    public List<DatasetSummary> available(String directory) throws IOException {
        Path root = Path.of(directory).toRealPath();
        var database = LocalFileEvidence.checked(root, ".state/state/index.sqlite3");
        var rows = new TreeMap<String,DatasetSummary>();
        for (var row : registry.datasets(database.toString())) {
            String id = (String)row.get("id");
            rows.put(id, new DatasetSummary(id, List.copyOf((List<String>)row.get("frequencies")),
                    (String)row.get("time_column"), (String)row.get("description")));
        }
        for (var index : catalog.indexes(root, null, new ArrayList<>())) {
            String scope = (String) index.get("scope");
            String id = index.get("dataset") instanceof String d && !d.isEmpty() ? d : scope;
            String freq = index.get("frequency") instanceof String f ? f : "";
            var previous = rows.get(id);
            var frequencies = new LinkedHashSet<String>();
            if (previous != null) frequencies.addAll(previous.frequencies());
            boolean changed = !freq.isEmpty() ? frequencies.add(freq) : previous == null;
            if (changed) {
                rows.put(id, new DatasetSummary(id, List.copyOf(frequencies),
                        previous == null ? (String) index.get("time_column") : previous.time_column(),
                        previous == null ? (String) index.get("name") : previous.description()));
            }
        }
        return List.copyOf(rows.values());
    }

    @SdkOperation("sdk.load")
    public CompletableFuture<Map<String,Object>> sdkLoad(Map<String,Object> args) {
        return jobs.io(() -> run(args, Output.ARROW));
    }

    @SdkOperation("sdk.download")
    public CompletableFuture<Map<String,Object>> sdkDownload(Map<String,Object> args) {
        return jobs.io(() -> run(args, Output.PLAN));
    }

    @SdkOperation("sdk.schema")
    public CompletableFuture<Map<String,Object>> sdkSchema(Map<String,Object> args) {
        return jobs.io(() -> Map.of("value", schema(args)));
    }

    public CompletableFuture<Map<String,Object>> sdkRecords(Map<String,Object> args) {
        return jobs.io(() -> run(args, Output.RECORDS));
    }

    private enum Output { PLAN, ARROW, RECORDS }

    private Map<String,Object> schema(Map<String,Object> args) throws IOException {
        Path root = Path.of((String) args.get("root")).toRealPath();
        String id = (String) args.get("dataset");
        var db = LocalFileEvidence.checked(root, ".state/state/index.sqlite3");
        var body = (Map<String,Object>) registry.registryDataset(Map.of("path", db.toString(), "id", id));
        if (body == null) {
            var direct = catalog.declaration(root, id);
            if (direct != null) return direct;
            var parts = id.split("/", -1);
            if (parts.length == 3) {
                var index = catalog.queryIndex(root, null, Map.of("dataset", id));
                if (index != null) return index;
            }
            throw new IllegalArgumentException("Unregistered dataset: " + id);
        }
        for (String frequency : (List<String>) body.get("frequencies")) {
            var declaration = catalog.declaration(root, id + "/" + frequency);
            if (declaration != null)
                body = contracts.forSdk(body, frequency, declaration, Map.of()).body();
        }
        return body;
    }

    private Map<String,Object> run(Map<String,Object> args, Output output) throws IOException {
        boolean load = output != Output.PLAN;
        Path root = Path.of((String)args.get("root")).toRealPath();
        String dataset = (String)args.get("dataset"), frequency = (String)args.get("frequency");
        String scope = (frequency == null || frequency.isEmpty()) ? dataset : dataset + "/" + frequency;
        var db = LocalFileEvidence.checked(root, ".state/state/index.sqlite3");
        boolean auto = Boolean.TRUE.equals(args.get("auto")), partial = Boolean.TRUE.equals(args.get("partial"));
        Map<String,Object> previous = (Map<String,Object>)args.get("transfer");
        boolean recheck = false;
        if (previous != null) {
            String error = SdkRequests.transferError(previous, scope);
            if (error != null) return Map.of("type","data","error",error);
            recheck = !((List<?>)previous.get("task_ids")).isEmpty();
        }

        var schema = (Map<String,Object>)registry.registryDataset(Map.of("path",db.toString(),"id",dataset));
        if (schema == null) schema = (Map<String,Object>)args.get("fallback");
        if (schema == null) schema = definitions.defaultBody(dataset);
        var overrides = (Map<String,Map<String,String>>)args.getOrDefault("patterns", Map.of());
        MarketRegistryView.Contract contract = null;
        Map<String,Object> criteria = null;
        var index = catalog.declaration(root, scope);
        boolean external = index != null && (schema == null || ranges.contract(schema, frequency, index) == null);
        if (schema != null && !external && (frequency == null || frequency.isEmpty())) {
            frequency = (String) definitions.schemaFrequency(Map.of(
                    "active", schema.get("active_frequency") == null ? "" : schema.get("active_frequency"),
                    "frequencies", schema.getOrDefault("frequencies", List.of())));
            scope = dataset + "/" + frequency;
            args = new LinkedHashMap<>(args);
            args.put("frequency", frequency);
            args.put("scope", scope);
            index = catalog.declaration(root, scope);
            external = index != null && ranges.contract(schema, frequency, index) == null;
        }
        if (external) {
            criteria = new LinkedHashMap<>(args);
            criteria.remove("patterns");
            criteria.put("descriptor", true);
            var keys = new ArrayList<String>(2);
            if (index.get("instrument_column") instanceof String ic && !ic.isEmpty()) keys.add(ic);
            if (index.get("time_column") instanceof String tc && !tc.isEmpty()) keys.add(tc);
            criteria.put("keys", keys);
            criteria.put("allowed", index.get("fields"));
        } else if (schema != null) {
            if (!((List<?>)schema.get("frequencies")).contains(frequency))
                throw new IllegalArgumentException("Frequency not declared in dataset: " + frequency);
            contract = contracts.forSdk(schema, frequency, index, overrides);
            criteria = new LinkedHashMap<>(args);
            criteria.put("frequency",frequency);
            criteria.put("asset",dataset.split("/")[1]);
            criteria.put("keys",List.of("instrument",frequency.equals("1d") ? "trading_date" : "datetime"));
            criteria.put("allowed",List.copyOf(contract.fields().keySet()));
            criteria.put("patterns",contract.patterns());
        } else if (load) {
            throw new IllegalArgumentException("No market query contract for " + dataset);
        }

        Map<String,Object> selected = null;
        boolean optional = false;
        if (criteria != null) {
            Object names = args.get("factos") == null ? args.get("fields") : args.get("factos");
            var fields = names instanceof String name ? List.of(name) : names instanceof List<?> list ? list : List.of();
            optional = !external && load && auto && previous == null && frequency.equals("1d") && definitions.supportsLimits((String)criteria.get("asset"))
                    && (fields.contains("limit_up") || fields.contains("limit_down"));
            if (optional) criteria.put("allowed",List.copyOf(definitions.columns("1d",(String)criteria.get("asset"),true).keySet()));
            selected = (Map<String,Object>)selection.querySelect(criteria);
        } else {
            selection.queryInstruments(args);
        }

        Map<String,Object> plan;
        try {
            plan = previous == null || recheck ? ranges.plan(args) : (Map<String,Object>)previous.get("plan");
        } catch (IOException invalidData) {
            if (!load) throw invalidData;
            return Map.of("type","data","error",Objects.toString(invalidData.getMessage(),"Cannot read local data"));
        }
        if (load && !auto && plan.get("adoption_failures") instanceof List<?> failures && !failures.isEmpty()) {
            return Map.of("type", "data", "error", String.valueOf(failures.get(0)));
        }
        var policy = ReadPolicy.fromPlan(plan,partial,auto && previous == null);
        if (Boolean.TRUE.equals(policy.get("fetch"))) return Map.of("fetch",true,"complete",load && !partial);
        if (!load) return Map.of("value",Map.of("status",policy.get("status"),"task_ids",List.of(),"plan",plan));
        if (optional) {
            criteria.put("allowed",List.copyOf(contract.fields().keySet()));
            selected = (Map<String,Object>)selection.querySelect(criteria);
        }
        if (policy.get("error") != null) {
            if (plan.get("unindexed") instanceof List<?> periods && !periods.isEmpty())
                return Map.of("type","data","error","Missing trading-day row-group index for " + periods);
            return Map.of("type","data","error",policy.get("error"));
        }
        if (external) {
            try {
                return descriptors.sdk(root, db, index, selected, plan, args, output == Output.RECORDS);
            } catch (IOException invalid) {
                return Map.of("type","data","error",Objects.toString(invalid.getMessage(),"Catalog query failed"));
            }
        }
        return read(root, scope, dataset, frequency, contract, args, selected, plan, policy, output == Output.RECORDS);
    }

    private Map<String,Object> read(Path root, String scope, String dataset, String frequency, MarketRegistryView.Contract contract,
                                    Map<String,Object> args, Map<String,Object> selected, Map<String,Object> plan,
                                    Map<String,Object> policy, boolean records) {
        var body = contract.body();
        var calendars = (Map<String,List<String>>)body.getOrDefault("calendars",Map.of());
        var fields = (List<String>)selected.get("fields");
        var request = new VerifiedMarketRead.Request(root.toString(),scope,dataset,frequency,(String)plan.get("start"),
                (String)plan.get("end"),contract.fields(),contract.timezone(),fields,(List<String>)selected.get("instruments"),
                args.get("instruments")==null,Boolean.TRUE.equals(args.get("partial")),
                WorkbenchQueries.micros((String)args.get("startTime"),true),WorkbenchQueries.micros((String)args.get("endTime"),false),
                null,0,(String)args.get("output"),calendars.getOrDefault(frequency,List.of()),(List<String>)policy.get("days"),
                Boolean.TRUE.equals(policy.get("pinSources")) ? (Map<String,String>)plan.get("source_hashes") : Map.of(),
                contracts.readableHashes(body,frequency),(String)body.get("source"),Boolean.TRUE.equals(body.get("synthetic")),
                (Map<String,Map<String,Map<String,Object>>>)body.getOrDefault("instruments",Map.of()));
        try {
            var result = new LinkedHashMap<>(records ? reader.records(request, (int) args.get("limit")) : reader.read(request,null));
            if (result.containsKey("error")) return result;
            var metadata = new LinkedHashMap<>((Map<String,Object>)result.get("metadata"));
            var gaps = (Collection<?>)plan.get("unavailable_days");
            if (!gaps.isEmpty()) metadata.put("unavailable_days",gaps);
            result.put("metadata",metadata);
            if (Boolean.TRUE.equals(result.get("empty"))) {
                var physical = new LinkedHashMap<String,String>();
                fields.forEach(f -> physical.put(f,contract.fields().get(f)));
                result.put("fields",physical); result.put("timezone",contract.timezone());
            }
            return result;
        } catch (IOException | IllegalArgumentException e) {
            return Map.of("type","data","error",Objects.toString(e.getMessage(), "Market query failed"));
        }
    }
}
