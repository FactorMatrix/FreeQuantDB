package org.freequantdb.core.management;

import java.util.List;
import java.util.Map;
import java.util.Set;

import org.springframework.stereotype.Service;

/** Select lifecycle actions from facts observed by the native owner. */
@Service
public class WorkerManagement implements ManagementDomain {
    private static final List<String> DRAINING = List.of(
            "seed_verification", "manual_seed", "easytier", "transfers", "manual_jobs");

    @Override
    public Set<String> operations() {
        return Set.of("worker.activity", "worker.release", "worker.tick", "worker.activate", "worker.cli", "worker.select");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "worker.activity" -> activity(args);
            case "worker.release" -> release(args);
            case "worker.tick" -> tick(args);
            case "worker.activate" -> activate(args);
            case "worker.cli" -> cli(args);
            case "worker.select" -> select(args);
            default -> throw new IllegalArgumentException("Unknown worker policy operation");
        };
    }

    private static boolean on(Map<String, Object> args, String key) {
        return Boolean.TRUE.equals(args.get(key));
    }

    private static Map<String, Boolean> cli(Map<String, Object> args) {
        String command = (String) args.get("command");
        String operation = (String) args.getOrDefault("operation", "");
        boolean stopGateway = "gateway".equals(command) && on(args, "stop");
        boolean open = "gateway".equals(command) && !stopGateway ||
                "provider".equals(command) && ("start".equals(operation) || "run".equals(operation));
        boolean activate = switch (command) {
            case "gateway", "service", "status", "logs", "jobs", "provider", "settings" -> false;
            case "task" -> "retry".equals(operation) || "resume".equals(operation);
            default -> true;
        };
        return Map.of("persist", "init".equals(command) || on(args, "root") && !stopGateway,
                "activate", on(args, "automatic") && activate, "opens_service", on(args, "automatic") && open);
    }

    private static Map<String, Boolean> select(Map<String, Object> args) {
        boolean save = on(args, "persist") || on(args, "activate") && !on(args, "saved") && !on(args, "envRoot");
        return Map.of("save", save, "remember", save || on(args, "activate") || on(args, "opens_service"),
                "explicit", on(args, "root") || on(args, "envRoot"));
    }

    private static Map<String, Object> activity(Map<String, Object> args) {
        if (on(args, "draining")) {
            return Map.of("keep", false, "checks", DRAINING);
        }
        if (on(args, "background")) {
            return Map.of("keep", true, "checks", List.of());
        }
        return Map.of("keep", false, "checks", List.of("seeding", "easytier", "transfers", "jobs", "subscriptions"));
    }

    private static Map<String, String> release(Map<String, Object> args) {
        if (on(args, "explicit")) return Map.of("status", "kept", "reason", "explicit_root");
        if (on(args, "gateway")) return Map.of("status", "kept", "reason", "active_gateway");
        if (!on(args, "background") || on(args, "manual_seed")) {
            return Map.of("status", "kept", "reason", "active_work");
        }
        if (((Number) args.get("requests")).intValue() > 1 || on(args, "work")) {
            return Map.of("status", "draining", "reason", "active_work");
        }
        return Map.of("status", args.containsKey("work") ? "stopping" : "inspect");
    }

    private static Map<String, Object> tick(Map<String, Object> args) {
        boolean running = !on(args, "closing") && !on(args, "stopping");
        boolean transfer = running && (on(args, "native") || on(args, "gateway"));
        return Map.of("schedule", running, "manual_provider", running && on(args, "manual_seed"),
                "transfer", transfer,
                "checks", running && !transfer ? List.of("seeding", "transfers") : List.of());
    }

    private static Map<String, Object> activate(Map<String, Object> args) {
        if (!(args.get("explicit") instanceof Boolean)) {
            throw new IllegalArgumentException("Explicit data directory activation must be boolean");
        }
        if (on(args, "closing") || on(args, "stopping")) {
            throw new IllegalArgumentException("The data worker has stopped");
        }
        return Map.of("status", "active", "explicit", on(args, "explicit") || on(args, "previously_explicit"));
    }
}
