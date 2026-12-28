package org.freequantdb.modules.maintenance.service;

import org.freequantdb.modules.market.service.AuditCoverage;
import org.freequantdb.modules.market.service.MarketDefinitions;

import org.freequantdb.modules.storage.service.SnapshotFiles;
import org.freequantdb.modules.download.repository.TaskStorage;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;

import static org.freequantdb.modules.market.service.AuditCoverage.*;
import static org.freequantdb.modules.maintenance.service.MaintenancePlan.id;
import static org.freequantdb.modules.maintenance.service.MaintenancePlan.sparse;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.stereotype.Service;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.validation.dto.CheckRequest;
import org.freequantdb.modules.validation.service.InspectionPolicy;
import org.freequantdb.modules.validation.service.MarketFileQualityService;
import org.freequantdb.modules.validation.service.PackageInspection;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;

@Service
public class MarketAudit {
    private final MaintenancePlan planner;
    private final InspectionPolicy policy;
    private final PackageInspection inspector;
    private final MarketDefinitions definitions;
    private final MarketFileQualityService physical;
    private final SnapshotFiles snapshots;
    private final AuditCoverage coverage;
    private final AuditRepair reports;
    private final TaskStorage tasks;
    private final InventoryQueryStorage inventory;
    private final ObjectMapper mapper;
    private final LocalCatalogFiles catalogs;

    public MarketAudit(
            MaintenancePlan planner,
            InspectionPolicy policy,
            PackageInspection inspector,
            MarketDefinitions definitions,
            MarketFileQualityService physical,
            SnapshotFiles snapshots,
            AuditCoverage coverage,
            AuditRepair reports,
            TaskStorage tasks,
            InventoryQueryStorage inventory,
            ObjectMapper mapper,
            LocalCatalogFiles catalogs) {
        this.planner = planner;
        this.policy = policy;
        this.inspector = inspector;
        this.definitions = definitions;
        this.physical = physical;
        this.snapshots = snapshots;
        this.coverage = coverage;
        this.reports = reports;
        this.tasks = tasks;
        this.inventory = inventory;
        this.mapper = mapper;
        this.catalogs = catalogs;
    }

    private static class Audit {
        final MaintenancePlan.Snapshot state;
        final List<Map<String, Object>> entries;
        final List<Map<String, Object>> rows = new ArrayList<>();
        final Map<String, Object> observations = new HashMap<>();
        final boolean deep;
        final long began = System.nanoTime();

        Audit(
                MaintenancePlan.Snapshot state,
                List<Map<String, Object>> entries,
                Map<String, Object> args) {
            this.state = state;
            this.entries = entries;
            this.deep = Boolean.TRUE.equals(args.get("deep"));
        }
    }

    public Map<String,Object> check(Path root, String primary, CheckRequest scope) throws IOException {
        var args = scope.options();
        if (args.get("frequency") == null) {
            var index = catalogs.queryIndex(root,primary,args);
            args.put("frequency",index.get("frequency"));
        }
        args.put("root",root.toString());
        var state = planner.snapshot(args);
        var published = new HashMap<String, Map<String, Object>>();
        var byHash = new HashMap<String, Map<String, Object>>();
        var choices = new ArrayList<Map<String, Object>>();
        var local = new ArrayList<Map<String, Object>>();
        for (var entry : state.published()) {
            published.put((String) entry.get("period"), entry);
            byHash.put(id(entry), entry);
            choices.add(facts(entry, state));
        }
        for (var row : state.active().values()) {
            var previous = map(row.get("body"));
            var entry = published.getOrDefault(previous.get("period"), previous);
            byHash.putIfAbsent(id(entry), entry);
            local.add(facts(entry, state));
        }
        var request = new HashMap<String, Object>();
        request.put("choices", choices);
        request.put("selected", local);
        request.put("from", state.bounds().first());
        request.put("to", state.bounds().last());
        Object preferred = args.get("granularity");
        request.put(
                "preferred",
                preferred != null
                        ? preferred
                        : args.get("month") != null
                                ? "month"
                                : args.get("year") != null ? "year" : "day");
        var selected = new LinkedHashMap<String, Map<String, Object>>();
        for (String hash : strings(policy.qualityTargets(request)))
            selected.put(hash, byHash.get(hash));
        if (state.published().stream().anyMatch(MaintenancePlan::sparse)) {
            for (Object raw : list(planner.plan(state, args).get("items"))) {
                var entry = map(map(raw).get("entry"));
                if (sparse(entry)) selected.putIfAbsent(id(entry), entry);
            }
        }
        var audit = new Audit(state,List.copyOf(selected.values()),args);
        for (var entry : audit.entries) {
            audit.state.guard().checked();
            inspect(audit,entry);
        }
        return report(audit);
    }

    private static Map<String, Object> facts(
            Map<String, Object> entry, MaintenancePlan.Snapshot s) {
        return Map.of(
                "hash",
                id(entry),
                "period",
                entry.get("period"),
                "days",
                entry.getOrDefault("trading_days", List.of()),
                "stale",
                s.stale().contains(id(entry)));
    }

    private void inspect(Audit audit, Map<String,Object> entry) throws IOException {
        var cached = audit.state.active().getOrDefault(entry.get("period"), Map.of());
        String active = id(map(cached.get("body")));
        boolean units = Boolean.TRUE.equals(audit.state.schema().get("units_confirmed"));
        var check =
                inspector.inspect(
                        audit.state.root(),
                        entry,
                        active,
                        audit.deep,
                        id(entry).equals(active) ? cached : Map.of(),
                        units);
        var result = map(check.get("result"));
        if (result.isEmpty()) {
            var request =
                    definitions.qualityRequest(
                            Path.of((String) check.get("path")),
                            entry,
                            audit.state.schema(),
                            List.of(),
                            Map.of());
            Map<String, Object> answer;
            try {
                answer = physical.inspectFile(request);
            } catch (IOException | RuntimeException error) {
                answer =
                        Map.of("error", Objects.toString(error.getMessage(), error.toString()));
            }
            result = inspector.finish(map(check.get("evidence")), answer);
        }
        append(audit, entry, result, check);
    }

    @SuppressWarnings("unchecked")
    private void append(
            Audit audit,
            Map<String, Object> entry,
            Map<String, Object> result,
            Map<String, Object> check)
            throws IOException {
        var row = new LinkedHashMap<>(result);
        var reasons = new ArrayList<>(strings(row.get("reason")));
        if (audit.state.stale().contains(id(entry))) {
            row.put("quality", "pending");
            reasons.add("aggregate_source_revision");
        }
        if (audit.deep
                && !sparse(entry)
                && Boolean.TRUE.equals(policy.qualityPassed(row))) {
            boolean recorded;
            try {
                recorded =
                        snapshots.recordAudit(
                                audit.state.guard().checked(),
                                entry,
                                Path.of((String) check.get("path")),
                                (List<Number>) check.get("stamp"));
            } catch (NoSuchFileException changed) {
                recorded = false;
            }
            if (!recorded) {
                row.put("file", "recheck_required");
                reasons.add("file_changed_during_check");
            }
        }
        if ("verified".equals(row.get("format"))
                && "verified".equals(row.get("bt_pieces"))
                && !list(row.get("trading_days")).isEmpty())
            audit.observations.put(id(entry), row.get("trading_days"));
        row.put("reason", reasons);
        row.put("entry", entry);
        audit.rows.add(row);
    }

    private Map<String, Object> report(Audit audit) throws IOException {
        var state = audit.state;
        state.guard().checked();
        var filters = new LinkedHashMap<String, Object>();
        filters.put("path", state.database().toString());
        filters.put("dataset", state.dataset());
        filters.put("frequency", state.frequency());
        filters.put("first", state.bounds().first());
        filters.put("last", state.bounds().last());
        var local = new ArrayList<Map<String, Object>>();
        for (Object raw : list(inventory.inventoryActive(filters)))
            local.add(mapper.readValue((String) map(raw).get("body"), new TypeReference<>() {}));
        var request = new HashMap<String, Object>();
        request.put("root", state.root().toString());
        request.put("schema", state.schema());
        request.put("frequency", state.frequency());
        request.put("start", state.bounds().first());
        request.put("end", state.bounds().last());
        request.put("published", state.published());
        request.put("local", local);
        request.put("observed", audit.observations);
        request.put("deep", audit.deep);
        var report = new LinkedHashMap<String, Object>();
        report.put("dataset", state.dataset());
        report.put("frequency", state.frequency());
        report.put("start_date", state.bounds().first());
        report.put("end_date", state.bounds().last());
        report.put("deep", audit.deep);
        report.put("rule_version", state.schema().getOrDefault("rule_version", "1"));
        report.put("created_at", Instant.now().toString());
        report.put("files", audit.rows);
        report.put("coverage", coverage.coverage(request));
        report.put("elapsed_seconds", (System.nanoTime() - audit.began) / 1_000_000_000.0);
        report.put("summary", reports.grade(audit.rows, Map.of()).get("summary"));
        state.guard().checked();
        report.put(
                "id",
                tasks.reportCreate(Map.of("path", state.database().toString(), "body", report)));
        return report;
    }
}
