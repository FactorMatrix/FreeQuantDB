package org.freequantdb.modules.query.service;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.sqlite.SnapshotFiles;
import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.download.repository.TaskStorage;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;

import static org.freequantdb.modules.query.service.AuditCoverage.*;
import static org.freequantdb.modules.query.service.MaintenancePlan.id;
import static org.freequantdb.modules.query.service.MaintenancePlan.sparse;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import jakarta.annotation.PreDestroy;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class MarketAudit implements ManagementDomain {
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
    private final AsyncOperations jobs;
    private static final long ABANDONED_NANOS = java.time.Duration.ofDays(1).toNanos();
    private final Map<String, Audit> audits = new ConcurrentHashMap<>();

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
            AsyncOperations jobs) {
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
        this.jobs = jobs;
    }

    private static class Audit {
        final MaintenancePlan.Snapshot state;
        final List<Map<String, Object>> entries;
        final List<Map<String, Object>> rows = new ArrayList<>();
        final List<String> plugins;
        final Map<String, Object> contract;
        final Map<String, Object> observations = new HashMap<>();
        final boolean deep;
        final long began = System.nanoTime();
        volatile long parkedAt = System.nanoTime();
        Map<String, Object> pending;

        Audit(
                MaintenancePlan.Snapshot state,
                List<Map<String, Object>> entries,
                Map<String, Object> args) {
            this.state = state;
            this.entries = entries;
            this.deep = Boolean.TRUE.equals(args.get("deep"));
            this.plugins = strings(args.get("plugins"));
            this.contract = map(args.get("contract"));
        }
    }

    @Override
    public Set<String> operations() {
        return Set.of("quality.audit_begin", "quality.audit_step", "quality.audit_close");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        if (operation.equals("quality.audit_close")) {
            audits.remove((String) args.get("id"));
            return true;
        }
        return jobs.submit(
                () -> {
                    try {
                        return operation.equals("quality.audit_begin") ? begin(args) : step(args);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e.getMessage(), e);
                    }
                });
    }

    private Map<String, Object> begin(Map<String, Object> args) throws IOException {
        long now = System.nanoTime();
        audits.entrySet()
                .removeIf(
                        item ->
                                item.getValue().parkedAt != 0
                                        && now - item.getValue().parkedAt > ABANDONED_NANOS);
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
        for (String hash : strings(policy.handle("quality.targets", request)))
            selected.put(hash, byHash.get(hash));
        if (state.published().stream().anyMatch(MaintenancePlan::sparse)) {
            for (Object raw : list(planner.plan(state, args).get("items"))) {
                var entry = map(map(raw).get("entry"));
                if (sparse(entry)) selected.putIfAbsent(id(entry), entry);
            }
        }
        String key = UUID.randomUUID().toString();
        audits.put(key, new Audit(state, List.copyOf(selected.values()), args));
        return Map.of("cursor", key, "total", selected.size());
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

    private Map<String, Object> step(Map<String, Object> args) throws IOException {
        String key = (String) args.get("id");
        Audit audit = audits.get(key);
        if (audit == null) throw new IllegalArgumentException("Audit cursor is closed");
        synchronized (audit) {
            audit.parkedAt = 0;
            try {
                return advance(audit, args, key);
            } finally {
                audit.parkedAt = System.nanoTime();
            }
        }
    }

    private Map<String, Object> advance(Audit audit, Map<String, Object> args, String key)
            throws IOException {
        audit.state.guard().checked();
        if (audit.pending != null) {
            if (!args.containsKey("answer"))
                throw new IllegalArgumentException("Audit codec response missing");
            var entry = audit.entries.get(audit.rows.size());
            append(
                    audit,
                    entry,
                    inspector.finish(map(audit.pending.get("evidence")), map(args.get("answer"))),
                    audit.pending);
            audit.pending = null;
        }
        int stop = Math.min(audit.rows.size() + 32, audit.entries.size());
        while (audit.rows.size() < stop) {
            var entry = audit.entries.get(audit.rows.size());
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
                                audit.plugins,
                                audit.contract);
                if (!sparse(entry)
                        || !Collections.disjoint(
                                strings(audit.state.schema().get("rules")), audit.plugins)) {
                    audit.pending = check;
                    return Map.of(
                            "done",
                            audit.rows.size(),
                            "total",
                            audit.entries.size(),
                            "entry",
                            entry,
                            "callback",
                            request);
                }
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
        if (audit.rows.size() == audit.entries.size()) {
            audits.remove(key);
            return Map.of("report", report(audit));
        }
        return Map.of("done", audit.rows.size(), "total", audit.entries.size());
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
                && Boolean.TRUE.equals(policy.handle("quality.passed", row))) {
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
        for (Object raw : list(inventory.handle("inventory.active", filters)))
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
                tasks.handle(
                        "storage.report_create",
                        Map.of("path", state.database().toString(), "body", report)));
        return report;
    }

    @PreDestroy
    void close() {
        audits.clear();
    }
}
