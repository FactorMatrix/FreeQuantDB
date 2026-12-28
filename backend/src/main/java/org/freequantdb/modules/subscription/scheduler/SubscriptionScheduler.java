package org.freequantdb.modules.subscription.scheduler;

import org.freequantdb.modules.jobs.JobScheduler;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;
import org.freequantdb.modules.subscription.service.SubscriptionManagement;

import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Schedule each due mirror once and persist the resulting batch registrations together. */
@Service
public class SubscriptionScheduler {
    private final DatasetRegistryApi registry;
    private final SubscriptionManagement policy;
    private final JobScheduler jobs;

    public SubscriptionScheduler(DatasetRegistryApi registry, SubscriptionManagement policy, JobScheduler jobs) {
        this.registry = registry;
        this.policy = policy;
        this.jobs = jobs;
    }

    public record Tick(Double wakeAt, List<String> started) {}

    public SubscriptionManagement.Inputs resumeWork(String database, Set<String> pending) {
        return policy.inputs(registry.registrySubscriptions(Map.of("path", database)), pending);
    }

    @SuppressWarnings("unchecked")
    public Tick runDue(String path, String scheduler, Set<String> initial, String source, double timestamp) {
        var rows = registry.registrySubscriptions(Map.of("path", path));
        var running = new LinkedHashMap<String,Map<String,Object>>();
        for (var id : policy.inputs(rows, Set.of()).jobs()) running.put(id, jobs.get(scheduler, id));
        var plan = policy.schedule(rows, running, initial, source, timestamp);
        if (!plan.finished().isEmpty())
            registry.registrySubscriptionSchedule(Map.of("path", path, "rows", plan.finished()));
        var batches = plan.batches();
        var started = new ArrayList<String>();
        for (var batch : batches.entrySet()) {
            var generations = new LinkedHashMap<String, Object>();
            for (var row : batch.getValue()) {
                var body = (Map<?, ?>) row.get("body");
                generations.put((String) row.get("id"), body.get("generation"));
            }
            var job = jobs.submit(scheduler, JobScheduler.Kind.subscription_check, Map.of("source", batch.getKey(), "checks", generations,
                    "download", true));
            var checked = new ArrayList<Map<String, Object>>();
            for (var row : batch.getValue()) {
                var body = new LinkedHashMap<>((Map<String, Object>) row.get("body"));
                body.put("running_job", job.get("job_id"));
                checked.add(Map.of("id", row.get("id"), "body", body, "next_run", row.get("next_run")));
                started.add((String) row.get("id"));
            }
            registry.registrySubscriptionSchedule(Map.of("path", path, "rows", checked));
        }
        return new Tick(plan.wakeAt(), started);
    }
}
