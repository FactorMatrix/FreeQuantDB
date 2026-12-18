package org.freequantdb.core.management;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.springframework.stereotype.Service;

@Service
public class JobManagement implements ManagementDomain {
    private static final Set<String> UNFINISHED = Set.of("queued", "running");
    private static final Map<String, List<String>> TRANSITIONS = Map.of(
            "running", List.of("queued"),
            "complete", List.of("running"),
            "failed", List.of("running"),
            "cancelled", List.of("queued", "running"),
            "", List.of("running"));

    @Override
    public Set<String> operations() {
        return Set.of("jobs.transitions", "jobs.queue", "jobs.project", "jobs.progress", "jobs.submit", "jobs.wait_states");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "jobs.transitions" -> TRANSITIONS;
            case "jobs.wait_states" -> Set.of("complete", "failed", "cancelled", "paused");
            case "jobs.queue" -> queue(args);
            case "jobs.project" -> project(args);
            case "jobs.progress" -> progress(args);
            case "jobs.submit" -> submit(args);
            default -> throw new IllegalArgumentException("Unknown job operation: " + operation);
        };
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> rows(Map<String, Object> args) {
        return (List<Map<String, Object>>) args.get("rows");
    }

    private static List<Map<String, Object>> queue(Map<String, Object> args) {
        int slots = ((Number) args.get("slots")).intValue();
        return rows(args).stream().limit(Math.max(0, slots)).toList();
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> project(Map<String, Object> args) {
        Set<String> authorized = Set.copyOf((List<String>) args.get("authorized"));
        List<Map<String, Object>> projected = new ArrayList<>();
        for (Map<String, Object> job : rows(args)) {
            if (UNFINISHED.contains(job.get("status")) && !authorized.contains(job.get("id"))) {
                Map<String, Object> paused = new LinkedHashMap<>(job);
                paused.put("status", "paused");
                paused.put("detail", "manual_resume_required");
                projected.add(paused);
            } else {
                projected.add(job);
            }
        }
        return projected;
    }

    private static Map<String, Object> progress(Map<String, Object> args) {
        double total = args.get("total") instanceof Number count ? count.doubleValue() : 0;
        double done = ((Number) args.get("done")).doubleValue();
        Map<String, Object> update = new LinkedHashMap<>();
        update.put("progress", total == 0 ? 0.0 : done / total);
        update.put("detail", args.get("detail"));
        return update;
    }

    private static Map<String, Object> submit(Map<String, Object> args) {
        if (Boolean.TRUE.equals(args.get("closed"))) {
            throw new IllegalArgumentException("Service jobs are stopping; restart the service before submitting work");
        }
        return Map.of("job_id", UUID.randomUUID().toString().replace("-", ""), "status", "queued");
    }
}
