package org.freequantdb.runtime;

import org.freequantdb.infrastructure.torrent.TransferWorker;
import org.freequantdb.modules.planning.service.CatalogInspection;
import org.freequantdb.modules.download.repository.TaskStorage;
import org.freequantdb.modules.download.service.DownloadManagement;
import org.freequantdb.modules.catalog.model.TaskView;

import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** The dashboard and SDK present the same stored tasks, independent of the native transport. */
@Service
public final class WorkbenchViews {
    private final DownloadManagement downloads;

    private final TaskStorage storage;
    private final TransferWorker transfers;

    public WorkbenchViews(DownloadManagement downloads, TaskStorage storage, TransferWorker transfers) {
        this.storage = storage;
        this.transfers = transfers;
        this.downloads = downloads;
    }

    @SuppressWarnings("unchecked")
    public Map<String,Object> tasks(Map<String,Object> args) {
        var filter = new HashMap<>((Map<String,Object>)args.get("filters"));
        if (!Set.of("dataset","frequency","status","month","exact_month","status_group","offset","limit")
                .containsAll(filter.keySet())) throw new IllegalArgumentException("Unexpected task filter");
        long offset = Math.max(0,Long.parseLong(filter.getOrDefault("offset",0).toString().strip()));
        int limit = (int)Math.min(200,Math.max(1,Long.parseLong(filter.getOrDefault("limit",50).toString().strip())));
        var rows = (List<?>) storage.taskList(Map.of("path",args.get("path"),"newest_first",true,"visible_only",true));
        var state = new HashMap<>(args);
        state.put("tasks",rows);
        var views = (List<Map<String,Object>>) transfers.downloadsTaskViews(state);
        filter.put("rows",views.stream().map(CatalogInspection::taskFacts).map(TaskView::project).toList());
        filter.put("offset",Math.min(offset,rows.size()));
        filter.put("limit",limit);
        var page = new LinkedHashMap<>((Map<String,Object>)downloads.downloadsList(filter));
        page.put("offset",offset);
        page.put("limit",limit);
        return page;
    }

    public Map<String,Object> emptySummary(java.time.LocalDate today) {
        var empty = new LinkedHashMap<String, Object>();
        empty.put("today", today.toString());
        empty.put("latest_daily_magnets", null);
        empty.put("totals", Map.of("registered", 0, "published", 0, "local_files", 0, "bytes", 0));
        empty.put("datasets", List.of());
        empty.put("issues", List.of());
        empty.put("issue_count", 0);
        empty.put("task_counts", Map.of());
        empty.put("latest_task", null);
        return empty;
    }
}
