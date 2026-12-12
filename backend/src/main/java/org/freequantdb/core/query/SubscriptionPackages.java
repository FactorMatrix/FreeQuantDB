package org.freequantdb.core.query;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.freequantdb.core.catalog.CatalogEnrollment;
import org.freequantdb.core.catalog.MagnetEntries;
import org.freequantdb.core.jobs.AsyncOperations;
import org.freequantdb.core.management.DatasetManagement;
import org.freequantdb.core.management.DownloadManagement;
import org.freequantdb.core.management.ManagementDomain;
import org.freequantdb.core.management.ScopeBounds;
import org.freequantdb.core.storage.InventoryQueryStorage;
import org.freequantdb.core.storage.LocalFileEvidence;
import org.freequantdb.core.storage.RegistryStorage;
import org.freequantdb.core.storage.TaskStorage;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.*;

/** Enroll only new packages whose published days are not already covered by verified local files. */
@Service
@SuppressWarnings("unchecked")
public class SubscriptionPackages implements ManagementDomain {
    private final DatasetManagement datasets;
    private final CatalogEnrollment enrollment;
    private final RegistryStorage registry;
    private final InventoryQueryStorage inventory;
    private final TaskStorage tasks;
    private final LocalRangePlan ranges;
    private final MarketReadService parquet;
    private final AsyncOperations jobs;
    private final ObjectMapper mapper;

    public SubscriptionPackages(DatasetManagement datasets, CatalogEnrollment enrollment, RegistryStorage registry,
                               InventoryQueryStorage inventory, TaskStorage tasks, LocalRangePlan ranges,
                               MarketReadService parquet, AsyncOperations jobs, ObjectMapper mapper) {
        this.datasets = datasets; this.enrollment = enrollment; this.registry = registry; this.inventory = inventory;
        this.tasks = tasks; this.ranges = ranges; this.parquet = parquet; this.jobs = jobs; this.mapper = mapper;
    }

    public Set<String> operations() { return Set.of("subscriptions.packages","subscriptions.resume_ids"); }
    public Object handle(String op, Map<String,Object> args) {
        var root = Path.of((String)args.get("root")).toAbsolutePath().normalize();
        var body = (Map<String,Object>) args.get("body");
        if (op.equals("subscriptions.resume_ids")) return resume(root,body);
        return jobs.submit(() -> {
            try { return select(root,body,(Map<String,Object>)args.get("snapshot")); }
            catch (IOException error) { throw new UncheckedIOException(error); }
        });
    }

    private static String db(Path root) { return root.resolve(".state/state/index.sqlite3").toString(); }
    private Map<String,Object> periods(Map<String,Object> body, ScopeBounds.Bounds bounds, List<?> packages) {
        var args = new HashMap<>(body);
        args.put("packages",packages); args.put("start",bounds.first()); args.put("end",bounds.last());
        return (Map<String,Object>)datasets.handle("dataset.plan",args);
    }

    public List<String> resume(Path root, Map<String,Object> body) {
        var bounds = ScopeBounds.resolve(body);
        var args = new HashMap<String,Object>();
        args.put("expected",periods(body,bounds,List.of()).get("expected"));
        args.put("first",bounds.first()); args.put("last",bounds.last());
        args.put("allow_fallback",body.get("allow_daily_fallback"));
        var rows = (List<Map<String,Object>>)tasks.handle("storage.task_subscription",Map.of("path",db(root),
                "id",body.get("dataset") + "/" + body.get("frequency"),"states",DownloadManagement.workStates()));
        var facts = new ArrayList<Map<String,Object>>();
        for (var row : rows) {
            var entry = (Map<?,?>)((Map<?,?>)row.get("body")).get("entry");
            facts.add(Map.of("id",row.get("id"),"period_kind",entry.get("period_kind"),"start_date",entry.get("start_date"),
                    "end_date",entry.get("end_date")));
        }
        args.put("tasks",facts);
        return (List<String>)enrollment.handle("catalog.resume",args);
    }

    public Map<String,Object> select(Path root, Map<String,Object> body, Map<String,Object> snapshot) throws IOException {
        var bounds = ScopeBounds.resolve(body);
        String scope = body.get("dataset") + "/" + body.get("frequency");
        var indexes = (List<Map<String,Object>>)snapshot.getOrDefault("datasets",List.of());
        var index = indexes.stream().filter(row -> scope.equals(row.get("scope"))).findFirst().orElse(Map.of());
        var scoped = ((List<Map<String,Object>>)snapshot.get("packages")).stream().filter(row -> scope.equals(row.get("scope"))).toList();
        var args = new HashMap<String,Object>();
        args.put("first",bounds.first()); args.put("last",bounds.last());
        args.put("provided",index.get("provided_range")); args.put("states",index.getOrDefault("period_states",Map.of()));
        args.put("packages",scoped);
        var positions = (Map<?,?>)enrollment.handle("catalog.scope_candidates",args);
        var packages = ((List<Integer>)positions.get("positions")).stream().map(scoped::get)
                .filter(row -> "available".equals(row.get("magnet_status"))).toList();
        var previous = registry.handle("registry.subscription_packages",Map.of("path",db(root),"id",scope));
        var plan = periods(body,bounds,packages);
        var selected = ((List<Integer>)plan.get("positions")).stream().map(packages::get).toList();
        args.put("previous",previous); args.put("packages",packages); args.put("selected",selected);
        args.put("added",snapshot.getOrDefault("added",List.of())); args.put("updated",snapshot.getOrDefault("updated",List.of()));
        var change = (Map<?,?>)enrollment.handle("catalog.enroll_changes",args);
        var result = new LinkedHashMap<String,Object>();
        result.put("entries",List.of());
        result.put("observed",Boolean.TRUE.equals(change.get("unchanged")) ? null : change.get("observed"));
        if (Boolean.TRUE.equals(change.get("unchanged"))) return result;
        var changed = ((List<Integer>)change.get("positions")).stream().map(selected::get).toList();
        if (changed.isEmpty()) return result;
        var needed = missing(root,bounds,index,changed,previous);
        var entries = new ArrayList<Map<String,Object>>();
        for (var p : needed) {
            var entry = MagnetEntries.entry((String)p.get("dataset"),(String)p.get("frequency"),(String)p.get("period"),(String)p.get("magnet"));
            entry.put("size",p.get("size_bytes"));
            entries.add(entry);
        }
        result.put("entries",entries);
        return result;
    }

    private record Verified(Map<String,Object> entry, Path file, long size, long modified) {
        boolean same(Path path) throws IOException {
            var stamp = LocalFileEvidence.stamp(path);
            return stamp != null && stamp.get(2).longValue() == size && stamp.get(3).longValue() == modified;
        }
    }

    private List<Map<String,Object>> missing(Path root, ScopeBounds.Bounds bounds, Map<String,Object> index,
                                            List<Map<String,Object>> selected, Object previous) throws IOException {
        String first = selected.stream().map(p -> (String)p.get("start_date")).min(String::compareTo).orElseThrow();
        String last = selected.stream().map(p -> (String)p.get("end_date")).max(String::compareTo).orElseThrow();
        if (bounds.first() != null && bounds.first().compareTo(first) > 0) first = bounds.first();
        if (bounds.last() != null && bounds.last().compareTo(last) < 0) last = bounds.last();
        String frequency = (String)index.get("frequency");
        var rows = (List<Map<String,Object>>)inventory.handle("inventory.active",Map.of("path",db(root),
                "dataset",index.get("dataset"),"frequency",frequency,"first",first,"last",last));
        if (rows.isEmpty()) return selected;
        var local = new LinkedHashMap<String,Object>();
        var verified = new LinkedHashMap<String,Verified>();
        for (var row : rows) {
            var entry = mapper.readValue((String)row.get("body"),new TypeReference<Map<String,Object>>() {});
            String file = (String)entry.get("file"), id = (String)entry.get("info_hash");
            local.put(file,id);
            if (!(row.get("size") instanceof Number length) || !(row.get("mtime_ns") instanceof Number modified)
                    || entry.get("size") instanceof Number declared && declared.longValue() != length.longValue()) continue;
            try {
                var candidate = new Verified(entry,LocalFileEvidence.readable(root,file),length.longValue(),modified.longValue());
                if (candidate.same(candidate.file)) verified.put(id,candidate);
            } catch (NoSuchFileException missing) { /* A missing local package provides no coverage. */ }
        }
        var schema = (Map<String,Object>)registry.handle("registry.dataset",Map.of("path",db(root),"id",index.get("dataset")));
        var contract = ranges.contract(schema,frequency,index);
        var args = new HashMap<String,Object>();
        args.put("local",local); args.put("ready",List.copyOf(verified.keySet())); args.put("previous",previous == null ? Map.of() : previous);
        args.put("market",contract != null); args.put("first",bounds.first()); args.put("last",bounds.last());
        args.put("packages",selected.stream().map(row -> {
            var p = new HashMap<>(row); p.put("rollup",row.get("rollup") instanceof Map<?,?> recipe && !recipe.isEmpty()); return p;
        }).toList());
        var proof = (Map<String,Object>) enrollment.handle("catalog.enroll_proof",args);
        var wanted = new TreeSet<>((Collection<String>)proof.get("wanted"));
        var covered = new HashSet<String>();
        if (!wanted.isEmpty() && contract != null) {
            for (var candidate : verified.values()) {
                var entry = candidate.entry;
                if (!Integer.valueOf(2).equals(entry.get("schema_version"))) { covered.addAll((List<String>)entry.get("trading_days")); continue; }
                String start = (String)entry.get("start_date"), end = (String)entry.get("end_date");
                String found = wanted.ceiling(start);
                if (found == null || found.compareTo(end) > 0) continue;
                try {
                    var history = LocalFileEvidence.readable(root,".state/history/" + entry.get("info_hash") + "/" + Path.of((String)entry.get("file")).getFileName());
                    if (!candidate.same(history) || !candidate.same(candidate.file)) continue;
                    var evidence = parquet.groups(new MarketReadService.GroupsRequest(history.toString(),contract.fields(),contract.timezone(),frequency,start,end,start,end));
                    if (evidence.get("groups") instanceof Map<?,?> dates && candidate.same(history) && candidate.same(candidate.file))
                        covered.addAll((Set<String>)dates.keySet());
                } catch (IOException | IllegalArgumentException unavailable) { /* Unreadable files cannot prove coverage. */ }
            }
        }
        args.putAll(proof); args.put("covered",List.copyOf(covered));
        return ((Collection<Integer>) enrollment.handle("catalog.uncovered",args)).stream().map(selected::get).toList();
    }
}
