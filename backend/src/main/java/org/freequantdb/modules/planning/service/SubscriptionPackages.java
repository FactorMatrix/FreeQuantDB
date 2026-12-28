package org.freequantdb.modules.planning.service;

import org.freequantdb.modules.query.service.LocalRangePlan;
import org.freequantdb.modules.query.service.MarketReadService;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.service.CatalogEnrollment;
import org.freequantdb.modules.download.model.MagnetEntries;
import org.freequantdb.modules.catalog.service.ScopeBounds;
import org.freequantdb.modules.download.api.DownloadTaskApi;
import org.freequantdb.modules.download.service.DownloadManagement;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.api.InventoryReadApi;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.*;

/** Enroll only new packages whose published days are not already covered by verified local files. */
@Service
@SuppressWarnings("unchecked")
public class SubscriptionPackages {
    private final PackagePlans plans;
    private final CatalogEnrollment enrollment;
    private final DatasetRegistryApi registry;
    private final InventoryReadApi inventory;
    private final DownloadTaskApi tasks;
    private final LocalRangePlan ranges;
    private final MarketReadService parquet;
    private final AsyncOperations jobs;
    private final ObjectMapper mapper;

    public SubscriptionPackages(PackagePlans plans, CatalogEnrollment enrollment, DatasetRegistryApi registry,
                               InventoryReadApi inventory, DownloadTaskApi tasks, LocalRangePlan ranges,
                               MarketReadService parquet, AsyncOperations jobs, ObjectMapper mapper) {
        this.plans = plans; this.enrollment = enrollment; this.registry = registry; this.inventory = inventory;
        this.tasks = tasks; this.ranges = ranges; this.parquet = parquet; this.jobs = jobs; this.mapper = mapper;
    }

    @SdkOperation("subscriptions.packages")
    public java.util.concurrent.CompletableFuture<Map<String,Object>> subscriptionsPackages(Map<String,Object> args) {
        var root = Path.of((String)args.get("root")).toAbsolutePath().normalize();
        var body = (Map<String,Object>) args.get("body");
        return jobs.io(() -> {
            var batch = select(root,body,(Map<String,Object>)args.get("snapshot"));
            var result = new LinkedHashMap<String,Object>();
            result.put("entries",batch.entries());
            result.put("observed",batch.observed());
            return result;
        });
    }

    private static String db(Path root) { return root.resolve(".state/state/index.sqlite3").toString(); }
    private static String resolveScope(Map<String,Object> body) {
        return org.freequantdb.modules.catalog.model.CatalogManifest.requireScope(body);
    }

    public List<String> resume(Path root, Map<String,Object> body) {
        var bounds = ScopeBounds.resolve(body);
        var expected = plans.periods(body,bounds,List.of()).expected();
        String scope = resolveScope(body);
        var rows = (List<Map<String,Object>>)tasks.taskSubscription(Map.of("path",db(root),
                "id",scope,"states",DownloadManagement.workStates()));
        var pending = new ArrayList<CatalogEnrollment.Pending>();
        for (var row : rows) {
            var entry = (Map<?,?>)((Map<?,?>)row.get("body")).get("entry");
            pending.add(new CatalogEnrollment.Pending((String)row.get("id"),(String)entry.get("period_kind"),
                    (String)entry.get("start_date"),(String)entry.get("end_date")));
        }
        return enrollment.resume(bounds,expected,Boolean.TRUE.equals(body.get("allow_daily_fallback")),pending);
    }

    public record Batch(List<Map<String,Object>> entries, Map<String,String> observed) {}

    public Batch select(Path root, Map<String,Object> body, Map<String,Object> snapshot) throws IOException {
        var bounds = ScopeBounds.resolve(body);
        String scope = resolveScope(body);
        var candidates = plans.candidates(scope,bounds,snapshot,true);
        var index = candidates.index();
        var packages = candidates.packages();
        var previous = registry.subscriptionPackages(Map.of("path",db(root),"id",scope));
        var plan = plans.periods(body,bounds,packages);
        var selected = plan.positions().stream().map(packages::get).toList();
        var change = enrollment.changes(bounds,packages,selected,previous,
                (Collection<String>)snapshot.getOrDefault("added",List.of()),
                (Collection<String>)snapshot.getOrDefault("updated",List.of()));
        var changed = change.positions().stream().map(selected::get).toList();
        if (changed.isEmpty()) return new Batch(List.of(),change.observed());
        var needed = missing(root,bounds,index,changed,previous);
        return new Batch(needed.stream().map(MagnetEntries::fromPackage).toList(),change.observed());
    }

    private record Verified(Map<String,Object> entry, Path file, long size, long modified) {
        boolean same(Path path) throws IOException {
            var stamp = LocalFileEvidence.stamp(path);
            return stamp != null && stamp.get(2).longValue() == size && stamp.get(3).longValue() == modified;
        }
    }

    private List<Map<String,Object>> missing(Path root, ScopeBounds.Bounds bounds, Map<String,Object> index,
                                            List<Map<String,Object>> selected, Map<String,String> previous) throws IOException {
        String first = selected.stream().map(p -> (String)p.get("start_date")).min(String::compareTo).orElseThrow();
        String last = selected.stream().map(p -> (String)p.get("end_date")).max(String::compareTo).orElseThrow();
        if (bounds.first() != null && bounds.first().compareTo(first) > 0) first = bounds.first();
        if (bounds.last() != null && bounds.last().compareTo(last) < 0) last = bounds.last();
        String scope = org.freequantdb.modules.catalog.model.CatalogManifest.requireScope(index);
        var rows = (List<Map<String,Object>>)inventory.inventoryActive(Map.of("path",db(root),
                "scope",scope,"first",first,"last",last));
        if (rows.isEmpty()) return selected;
        var local = new LinkedHashMap<String,String>();
        var verified = new LinkedHashMap<String,Verified>();
        for (var row : rows) {
            var entry = mapper.readValue((String)row.get("body"),new TypeReference<Map<String,Object>>() {});
            String file = (String)entry.get("file");
            String id = entry.get("info_hash") instanceof String h && !h.isBlank() ? h : (String)entry.get("local_hash");
            local.put(file,id);
            if (!(row.get("size") instanceof Number length) || !(row.get("mtime_ns") instanceof Number modified)
                    || entry.get("size") instanceof Number declared && declared.longValue() != length.longValue()) continue;
            try {
                var candidate = new Verified(entry,LocalFileEvidence.readable(root,file),length.longValue(),modified.longValue());
                if (candidate.same(candidate.file)) verified.put(id,candidate);
            } catch (NoSuchFileException missing) { /* A missing local package provides no coverage. */ }
        }
        String marketVariant = null;
        var schema = (Map<String,Object>)registry.registryDataset(Map.of("path",db(root),"id",scope));
        if (schema == null) {
            int slash = scope.lastIndexOf('/');
            if (slash > 0 && slash < scope.length() - 1) {
                String parent = scope.substring(0, slash);
                String leaf = scope.substring(slash + 1);
                var parentSchema = (Map<String,Object>)registry.registryDataset(Map.of("path",db(root),"id",parent));
                if (parentSchema != null && parentSchema.get("frequencies") instanceof List<?> freqs && freqs.contains(leaf)) {
                    schema = parentSchema;
                    marketVariant = leaf;
                }
            }
        } else if (schema.get("frequencies") instanceof List<?> freqs && freqs.size() == 1) {
            marketVariant = String.valueOf(freqs.get(0));
        }
        var contract = marketVariant == null ? null : ranges.contract(schema, marketVariant, index);
        var proof = enrollment.proof(bounds, selected, verified.keySet(), local,
                previous == null ? Map.of() : previous, contract != null);
        var wanted = proof.wanted();
        var covered = new HashSet<String>();
        if (!wanted.isEmpty() && contract != null) {
            for (var candidate : verified.values()) {
                var entry = candidate.entry;
                if (!Integer.valueOf(2).equals(entry.get("schema_version"))) { covered.addAll((List<String>)entry.get("trading_days")); continue; }
                String start = (String)entry.get("start_date"), end = (String)entry.get("end_date");
                String found = wanted.ceiling(start);
                if (found == null || found.compareTo(end) > 0) continue;
                try {
                    String storageId = entry.get("info_hash") instanceof String h && !h.isBlank() ? h : (String)entry.get("local_hash");
                    var history = LocalFileEvidence.readable(root,".state/history/" + storageId + "/" + Path.of((String)entry.get("file")).getFileName());
                    if (!candidate.same(history) || !candidate.same(candidate.file)) continue;
                    var evidence = parquet.groups(new MarketReadService.GroupsRequest(history.toString(),contract.fields(),contract.timezone(),marketVariant,start,end,start,end));
                    if (evidence.get("groups") instanceof Map<?,?> dates && candidate.same(history) && candidate.same(candidate.file))
                        covered.addAll((Set<String>)dates.keySet());
                } catch (IOException | IllegalArgumentException unavailable) { /* Unreadable files cannot prove coverage. */ }
            }
        }
        return proof.uncovered(covered).stream().map(selected::get).toList();
    }
}
