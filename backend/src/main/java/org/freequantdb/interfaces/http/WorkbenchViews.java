package org.freequantdb.interfaces.http;

import org.freequantdb.infrastructure.torrent.TransferWorker;
import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.catalog.service.CatalogInspection;
import org.freequantdb.modules.download.repository.TaskStorage;
import org.freequantdb.modules.download.service.DownloadManagement;
import org.freequantdb.modules.download.vo.TaskView;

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

    private final TaskStorage storage;
    private final TransferWorker transfers;

    public WorkbenchViews(DownloadManagement downloads, TaskStorage storage, TransferWorker transfers) {
        this.storage = storage;
        this.transfers = transfers;
        this.downloads = downloads;
    }

    @Override public Set<String> operations() {
        return Set.of("workbench.tasks", "workbench.summary", "workbench.overview_status", "workbench.activity");
    }

    @Override public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "workbench.tasks" -> tasks(args);
            case "workbench.summary" -> summary(args);
            case "workbench.overview_status" -> Map.of("activity", flag(args, "activity"), "summary",
                    args.get("generation") != null && !args.get("generation").equals(args.get("current")));
            case "workbench.activity" -> flag(args, "activity");
            default -> throw new IllegalArgumentException("Unknown workbench view");
        };
    }

    @SuppressWarnings("unchecked")
    private Map<String,Object> tasks(Map<String,Object> args) {
        var filter = new HashMap<>((Map<String,Object>)args.get("filters"));
        if (!Set.of("dataset","frequency","status","month","exact_month","status_group","offset","limit")
                .containsAll(filter.keySet())) throw new IllegalArgumentException("Unexpected task filter");
        long offset = Math.max(0,Long.parseLong(filter.getOrDefault("offset",0).toString().strip()));
        int limit = (int)Math.min(200,Math.max(1,Long.parseLong(filter.getOrDefault("limit",50).toString().strip())));
        var rows = (List<?>) storage.handle("storage.task_list",
                Map.of("path",args.get("path"),"newest_first",true,"visible_only",true));
        var state = new HashMap<>(args);
        state.put("tasks",rows);
        var views = (List<Map<String,Object>>) transfers.handle("downloads.task_views",state);
        filter.put("rows",views.stream().map(CatalogInspection::taskFacts).map(TaskView::project).toList());
        filter.put("offset",Math.min(offset,rows.size()));
        filter.put("limit",limit);
        var page = new LinkedHashMap<>((Map<String,Object>)downloads.handle("downloads.list",filter));
        page.put("offset",offset);
        page.put("limit",limit);
        return page;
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
