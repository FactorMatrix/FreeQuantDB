package org.freequantdb.modules.maintenance.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.InventoryRevisions;
import org.freequantdb.modules.catalog.service.CatalogSelection;
import org.freequantdb.modules.catalog.service.ScopeBounds;
import org.freequantdb.modules.maintenance.model.PackagePlan;
import org.freequantdb.modules.query.service.RangeEvidence;
import org.freequantdb.modules.validation.service.PackageInspection;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.api.InventoryReadApi;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;

import static org.freequantdb.modules.market.service.AuditCoverage.*;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.*;

/** A single inventory snapshot serves both the package planner and the local audit. */
@Service
public class MaintenancePlan {
    private final InventoryReadApi inventory;
    private final DatasetRegistryApi registry;
    private final CatalogSelection selection;
    private final PackagePlan planner;
    private final PackageInspection inspector;
    private final ObjectMapper mapper;
    private final AsyncOperations jobs;

    public MaintenancePlan(
            InventoryReadApi inventory,
            DatasetRegistryApi registry,
            CatalogSelection selection,
            PackagePlan planner,
            PackageInspection inspector,
            ObjectMapper mapper,
            AsyncOperations jobs) {
        this.inventory = inventory;
        this.registry = registry;
        this.selection = selection;
        this.planner = planner;
        this.inspector = inspector;
        this.mapper = mapper;
        this.jobs = jobs;
    }

    @SdkOperation("quality.package_plan")
    public CompletableFuture<Map<String,Object>> packagePlan(Map<String, Object> args) {
        return jobs.submit(
                () -> {
                    try {
                        return Map.of("result", plan(snapshot(args), args));
                    } catch (IOException e) {
                        throw new UncheckedIOException(e.getMessage(), e);
                    }
                });
    }

    record Snapshot(
            WorkerRoot guard,
            Path root,
            Path database,
            String scope,
            String marketVariant,
            ScopeBounds.Bounds bounds,
            Map<String, Object> schema,
            List<Map<String, Object>> published,
            Map<String, Map<String, Object>> active,
            Set<String> stale) {}

    Snapshot snapshot(Map<String, Object> args) throws IOException {
        Path root = Path.of((String) args.get("root")).toRealPath();
        WorkerRoot guard = WorkerRoot.forNativeSession(root);
        Path database = LocalFileEvidence.checked(root, ".state/state/index.sqlite3");
        String scope = org.freequantdb.modules.catalog.model.CatalogManifest.requireScope(args);
        String marketVariant = null;
        var schema = map(registry.registryDataset(Map.of("id", scope, "path", database.toString())));
        if (schema.isEmpty()) {
            int slash = scope.lastIndexOf('/');
            if (slash > 0 && slash < scope.length() - 1) {
                String parent = scope.substring(0, slash);
                String leaf = scope.substring(slash + 1);
                var candidate = map(registry.registryDataset(Map.of("id", parent, "path", database.toString())));
                if (!candidate.isEmpty() && candidate.get("frequencies") instanceof List<?> freqs && freqs.contains(leaf)) {
                    schema = candidate;
                    marketVariant = leaf;
                }
            }
        } else if (schema.get("frequencies") instanceof List<?> freqs && freqs.size() == 1) {
            marketVariant = String.valueOf(freqs.get(0));
        }
        if (schema.isEmpty())
            throw new IllegalArgumentException("Unregistered dataset scope: " + scope);
        var bounds = (ScopeBounds.Bounds) selection.indexBounds(args);
        var snapshot =
                inventory.marketInventoryByScope(
                        database, scope, bounds.first(), bounds.last(), true, true);
        var active = new LinkedHashMap<String, Map<String, Object>>();
        var byId = new LinkedHashMap<String, Map<String, Object>>();
        for (var entry : snapshot.published()) byId.put(id(entry), entry);
        for (var row : snapshot.active()) {
            var entry = map(row.get("body"));
            byId.putIfAbsent(id(entry), entry);
            active.put((String) entry.get("period"), row);
        }
        var archives = new ArrayList<RangeEvidence.Archive>();
        var stale = new HashSet<String>();
        for (var entry : byId.values()) {
            if (!InventoryRevisions.needsChildDigests(
                    (String) entry.get("period_kind"), sparse(entry))) continue;
            @SuppressWarnings("unchecked")
            var sources = (Map<String, String>) entry.get("daily_sources");
            archives.add(
                    new RangeEvidence.Archive(id(entry), (String) entry.get("period"), sources));
            stale.add(id(entry));
        }
        if (!archives.isEmpty()) {
            var children =
                    snapshot.children().stream()
                            .map(r -> mapper.convertValue(r, RangeEvidence.Child.class))
                            .toList();
            stale.removeAll(RangeEvidence.current(new RangeEvidence.History(children, archives)));
        }
        return new Snapshot(
                guard,
                guard.checked(),
                database,
                scope,
                marketVariant,
                bounds,
                schema,
                snapshot.published(),
                active,
                stale);
    }

    private static long rank(Map<String, Object> entry) {
        long revision = ((Number) entry.get("version")).longValue();
        return sparse(entry) || entry.get("published_version") != null ? -revision : revision;
    }

    static String id(Map<String, Object> entry) {
        return (String) entry.get("info_hash");
    }

    static boolean sparse(Map<String, Object> entry) {
        return Integer.valueOf(2).equals(entry.get("schema_version"));
    }

    Map<String, Object> plan(Snapshot s, Map<String, Object> args) throws IOException {
        var entries = s.published;
        if (args.get("public_periods") instanceof Collection<?> periods) {
            var allowed = new HashSet<>(periods);
            entries =
                    entries.stream()
                            .filter(e -> !sparse(e) || allowed.contains(e.get("period")))
                            .toList();
        }
        var metadata = new ArrayList<Map<String, Object>>();
        var stale = new HashSet<Integer>();
        for (var entry : entries) {
            int index = metadata.size();
            var meta = new LinkedHashMap<String, Object>();
            meta.put("index", index);
            meta.put("kind", entry.get("period_kind"));
            meta.put("period", entry.get("period"));
            meta.put("start", entry.get("start_date"));
            meta.put("end", entry.get("end_date"));
            meta.put("size", entry.get("size"));
            meta.put("days", entry.get("trading_days"));
            meta.put("sparse", sparse(entry));
            metadata.add(meta);
            if (s.stale.contains(id(entry))) stale.add(index);
        }
        var range = new LinkedHashMap<String, Object>();
        range.put("entries", metadata);
        range.put("start", s.bounds.first());
        range.put("end", s.bounds.last());
        range.put("year", args.get("year") != null);
        range.put("month", args.get("month") != null);
        range.put("calendar", s.marketVariant == null ? List.of() : map(s.schema.get("calendars")).getOrDefault(s.marketVariant, List.of()));
        range.put("granularity", args.get("granularity"));
        range.put("fallback", args.getOrDefault("allow_daily_fallback", false));
        var scoped = new LinkedHashMap<>(map(planner.queryPackagerange(range)));
        var candidates = list(scoped.remove("candidates"));
        var eligible =
                new LinkedHashMap<>(
                        map(
                                planner.queryPackageeligible(Map.of(
                                                "candidates",
                                                candidates,
                                                "daily",
                                                scoped.remove("daily"),
                                                "stale",
                                                stale,
                                                "kind",
                                                scoped.get("expected_kind"),
                                                "fallback",
                                                range.get("fallback")))));
        var observations = new ArrayList<Map<String, Object>>();
        for (Object idx : list(eligible.remove("eligible"))) {
            int i = ((Number) idx).intValue();
            var entry = entries.get(i);
            var row = s.active.getOrDefault(entry.get("period"), Map.of());
            var previous = map(row.get("body"));
            boolean current = id(entry).equals(id(previous));
            var evidence =
                    inspector.inspect(
                            s.root, entry, id(previous), false, current ? row : Map.of(), false);
            var meta = metadata.get(i);
            meta.put("local", map(evidence.get("result")).get("file"));
            meta.put("current", current);
            meta.put(
                    "supersedes",
                    !previous.isEmpty()
                            && InventoryRevisions.compare(rank(previous), rank(entry)) < 0);
            observations.add(meta);
        }
        var request = new LinkedHashMap<String, Object>();
        request.put("entries", observations);
        request.put("start", s.bounds.first());
        request.put("end", s.bounds.last());
        request.put("expected", scoped.get("expected_kind"));
        request.put("preferred", scoped.remove("preferred"));
        var planned = new LinkedHashMap<>(map(planner.queryPackageplan(request)));
        var items = new ArrayList<Map<String, Object>>();
        for (Object raw : list(planned.get("items"))) {
            var item = new LinkedHashMap<>(map(raw));
            item.put("entry", entries.get(((Number) item.remove("index")).intValue()));
            items.add(item);
        }
        planned.put("items", items);
        var stalePackages = new ArrayList<Map<String, Object>>();
        for (Object candidate : candidates) {
            int index = ((Number) candidate).intValue();
            if (stale.contains(index)) stalePackages.add(entries.get(index));
        }
        planned.put("stale_packages", stalePackages);
        planned.put("scope", s.scope);
        planned.put("start_date", s.bounds.first());
        planned.put("end_date", s.bounds.last());
        planned.putAll(scoped);
        planned.putAll(eligible);
        return planned;
    }
}
