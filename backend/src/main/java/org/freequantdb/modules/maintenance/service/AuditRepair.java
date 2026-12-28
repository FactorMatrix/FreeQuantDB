package org.freequantdb.modules.maintenance.service;

import org.freequantdb.modules.download.repository.TaskStorage;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;
import org.freequantdb.modules.download.service.LocalMaintenance;
import org.freequantdb.modules.validation.service.InspectionPolicy;

import static org.freequantdb.modules.market.service.AuditCoverage.*;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Path;
import java.util.*;

@Service
public class AuditRepair {
    private final InspectionPolicy policy;
    private final LocalMaintenance maintenance;
    private final InventoryQueryStorage inventory;
    private final TaskStorage tasks;

    public AuditRepair(
            InspectionPolicy policy,
            LocalMaintenance maintenance,
            InventoryQueryStorage inventory,
            TaskStorage tasks) {
        this.policy = policy;
        this.maintenance = maintenance;
        this.inventory = inventory;
        this.tasks = tasks;
    }

    public Map<String,Object> repair(Path root, Map<String,Object> report, boolean dryRun) throws IOException {
        if (!(report.get("files") instanceof List<?>) || !(report.get("coverage") instanceof Map<?,?>))
            throw new IllegalArgumentException("Invalid audit report");
        var files = list(report.get("files"));
        var coverage = map(report.get("coverage"));
        var plan = grade(files, coverage);
        var items = selected(files, plan.get("items"), true);
        var result = new LinkedHashMap<String, Object>();
        result.put("items", items);
        result.put("bytes", plan.get("bytes"));
        result.put(
                "unrepairable_source_content",
                selected(files, plan.get("blocked"), false));
        result.put(
                "source_record_gaps",
                selected(
                        list(coverage.get("instruments")),
                        plan.get("gaps"),
                        false));
        result.put("stale_packages", selected(files, plan.get("stale"), true));
        result.put(
                "source_unpublished",
                selected(
                        list(coverage.get("days")),
                        plan.get("unpublished"),
                        false));
        result.put("pending_metadata", plan.get("pending"));
        var ids =
                dryRun
                        ? List.of()
                        : tasks.enqueueRepair(
                                LocalFileEvidence.checked(
                                        root, ".state/state/index.sqlite3"),
                                items,
                                inventory,
                                maintenance);
        result.put("task_ids", ids);
        return result;
    }

    Map<String, Object> grade(List<?> rows, Map<String, Object> coverage) {
        var facts = new ArrayList<Map<String, Object>>();
        for (var raw : rows) {
            var row = map(raw);
            var fact = new HashMap<String, Object>();
            for (String key : List.of("file", "format", "quality")) fact.put(key, row.get(key));
            fact.put("bt", row.get("bt_pieces"));
            fact.put("reasons", row.get("reason"));
            fact.put("size", map(row.get("entry")).get("size"));
            facts.add(fact);
        }
        var args = new HashMap<String, Object>();
        args.put("files", facts);
        args.put(
                "records",
                list(coverage.get("instruments")).stream().map(r -> map(r).get("status")).toList());
        args.put(
                "dates",
                list(coverage.get("days")).stream().map(r -> map(r).get("status")).toList());
        args.put("coverage", coverage.get("status"));
        return map(policy.qualityReport(args));
    }

    private static List<Map<String, Object>> selected(
            List<?> rows, Object positions, boolean entries) {
        return list(positions).stream()
                .map(index -> map(rows.get(((Number) index).intValue())))
                .map(row -> entries ? map(row.get("entry")) : row)
                .toList();
    }
}
