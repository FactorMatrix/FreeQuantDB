package org.freequantdb.infrastructure.sqlite;

import org.freequantdb.common.SdkOperation;

import java.util.List;
import java.util.Map;

import org.springframework.stereotype.Service;

/** Select a data root and startup intent for SDK and command-line callers. */
@Service
public class WorkerManagement {
    @SdkOperation("worker.cli")
    public Object workerCli(Map<String, Object> args) {
        return cli(args);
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
            case "gateway", "service", "status", "logs", "jobs", "provider", "settings", "mcp", "skill" -> false;
            case "task" -> "retry".equals(operation) || "resume".equals(operation);
            default -> true;
        };
        return Map.of("persist", "init".equals(command) || on(args, "root") && !stopGateway,
                "activate", on(args, "automatic") && activate, "opens_service", on(args, "automatic") && open);
    }

    public static List<Map<String, Object>> selectionSteps(Map<String, Object> args, List<String> previous) {
        boolean activate = on(args, "activate"), persist = on(args, "persist");
        boolean save = persist || activate && !on(args, "saved") && !on(args, "envRoot");
        var actions = new java.util.ArrayList<Map<String, Object>>();
        if (save || activate || on(args, "opens_service")) actions.add(Map.of("action", "remember"));
        if (persist && !previous.isEmpty()) {
            if (activate) actions.add(Map.of("action", "ensure"));
            for (String root : previous) actions.add(Map.of("action", "release", "root", root));
        }
        if (activate) actions.add(Map.of("action", "activate", "explicit", on(args, "root") || on(args, "envRoot")));
        if (save) actions.add(Map.of("action", "save"));
        return actions;
    }
}
