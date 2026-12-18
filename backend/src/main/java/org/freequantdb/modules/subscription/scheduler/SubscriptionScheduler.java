package org.freequantdb.modules.subscription.scheduler;

import org.freequantdb.interfaces.sdk.JobScheduler;
import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.storage.repository.RegistryStorage;
import org.freequantdb.modules.subscription.service.SubscriptionManagement;

import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Schedule each due mirror once and persist the resulting batch registrations together. */
@Service
public class SubscriptionScheduler implements ManagementDomain {
    private final RegistryStorage registry;
    private final SubscriptionManagement policy;
    private final JobScheduler jobs;

    public SubscriptionScheduler(RegistryStorage registry, SubscriptionManagement policy, JobScheduler jobs) {
        this.registry = registry;
        this.policy = policy;
        this.jobs = jobs;
    }

    @Override public Set<String> operations() { return Set.of("subscriptions.resume_work", "subscriptions.run_due"); }

    @Override public Object handle(String operation, Map<String, Object> args) {
        Object path = args.get("path");
        Object rows = registry.handle("registry.subscriptions", Map.of("path", path));
        if (operation.equals("subscriptions.resume_work")) {
            return policy.handle("subscriptions.schedule_inputs", Map.of("rows", rows, "resume_pending", args.get("pending")));
        }
        return run(args, rows);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> run(Map<String, Object> args, Object rows) {
        Object path = args.get("path"), scheduler = args.get("scheduler");
        var scheduled = (Map<String, Object>) policy.handle("subscriptions.schedule_inputs", Map.of("rows", rows, "resume_pending", List.of()));
        var running = new LinkedHashMap<String, Object>();
        for (var identity : (Set<String>) scheduled.get("jobs")) {
            running.put(identity, jobs.handle("jobs.scheduler_get", Map.of("scheduler", scheduler, "id", identity)));
        }
        var plan = (Map<String, Object>) policy.handle("subscriptions.schedule", Map.of(
                "rows", rows, "jobs", running, "initial_checks", args.get("initial_checks"),
                "default_source", args.get("default_source"), "timestamp", args.get("timestamp")));
        var updates = (List<Map<String, Object>>) plan.get("finished");
        if (!updates.isEmpty()) registry.handle("registry.subscription_schedule", Map.of("path", path, "rows", updates));
        var batches = (Map<String, List<Map<String, Object>>>) plan.get("batches");
        var started = new ArrayList<Object>();
        for (var batch : batches.entrySet()) {
            var generations = new LinkedHashMap<String, Object>();
            for (var row : batch.getValue()) {
                var body = (Map<?, ?>) row.get("body");
                generations.put((String) row.get("id"), body.get("generation"));
            }
            var job = (Map<?, ?>) jobs.handle("jobs.scheduler_submit", Map.of("scheduler", scheduler,
                    "kind", "subscription_check", "args", Map.of("source", batch.getKey(), "checks", generations,
                    "download", args.get("background"))));
            var checked = new ArrayList<Map<String, Object>>();
            for (var row : batch.getValue()) {
                var body = new LinkedHashMap<>((Map<String, Object>) row.get("body"));
                body.put("running_job", job.get("job_id"));
                checked.add(Map.of("id", row.get("id"), "body", body, "next_run", row.get("next_run")));
                started.add(row.get("id"));
            }
            registry.handle("registry.subscription_schedule", Map.of("path", path, "rows", checked));
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("wake_at", plan.get("wake_at"));
        result.put("started", started);
        return result;
    }
}
