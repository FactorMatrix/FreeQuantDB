package org.freequantdb.core.gateway;

import org.freequantdb.core.management.DownloadManagement;
import org.freequantdb.core.management.ManagementDomain;
import org.freequantdb.core.management.TaskView;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** The dashboard and SDK present the same stored tasks, independent of the native transport. */
@Service
public final class WorkbenchViews implements ManagementDomain {
    private final DownloadManagement downloads;

    public WorkbenchViews(DownloadManagement downloads) {
        this.downloads = downloads;
    }

    @Override public Set<String> operations() {
        return Set.of("workbench.tasks", "workbench.summary", "workbench.overview_status", "workbench.activity");
    }

    @Override public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "workbench.tasks" -> {
                var input = new HashMap<>(args);
                input.put("rows", ((List<?>) args.get("rows")).stream().map(TaskView::project).toList());
                yield downloads.handle("downloads.list", input);
            }
            case "workbench.summary" -> summary(args);
            case "workbench.overview_status" -> Map.of("activity", flag(args, "activity"), "summary",
                    args.get("generation") != null && !args.get("generation").equals(args.get("current")));
            case "workbench.activity" -> flag(args, "activity");
            default -> throw new IllegalArgumentException("Unknown workbench view");
        };
    }

    private static boolean flag(Map<String, Object> args, String key) {
        if ("true".equals(args.get(key))) return true;
        if ("false".equals(args.get(key))) return false;
        throw new IllegalArgumentException(key + " must be true or false");
    }

    private static Map<String, Object> summary(Map<String, Object> args) {
        boolean runtime = flag(args, "include_runtime");
        var plan = new LinkedHashMap<String, Object>();
        plan.put("runtime", runtime);
        plan.put("activity", !runtime);
        if (args.get("today") != null) {
            var empty = new LinkedHashMap<String, Object>();
            empty.put("today", args.get("today"));
            empty.put("latest_daily_magnets", null);
            empty.put("totals", Map.of("registered", 0, "published", 0, "local_files", 0, "bytes", 0));
            empty.put("datasets", List.of());
            empty.put("issues", List.of());
            empty.put("issue_count", 0);
            empty.put("task_counts", Map.of());
            empty.put("latest_task", null);
            plan.put("empty", empty);
        }
        return plan;
    }
}
