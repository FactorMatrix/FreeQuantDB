package org.freequantdb.modules.download.api;

import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.modules.download.model.ResumeTransition;
import org.freequantdb.modules.download.service.LocalMaintenance;
import org.freequantdb.modules.storage.api.InventoryReadApi;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Public API for download task persistence, queue scheduling queries, and repair enqueueing.
 * External modules must depend on this interface instead of {@code modules.download.repository}.
 */
public interface DownloadTaskApi {
    record TaskPage(List<Map<String, Object>> rows, List<Map<String, Object>> groups,
                    Map<String, Integer> counts, int total) {}

    Set<String> authorized(Path database);
    Object taskActivity(Map<String, Object> args);
    Object removeTaskHistory(Map<String, Object> args);
    Object clearTaskHistory(Map<String, Object> args);
    Object taskGet(Map<String, Object> args);
    Object taskSet(Map<String, Object> args);
    Object taskObserve(Map<String, Object> args);
    Object taskEnqueue(Map<String, Object> args);
    Object taskPackages(Map<String, Object> args);
    void resume(String database, List<String> ids, ResumeTransition transition);
    Object taskSubscribe(Map<String, Object> args);
    Object taskList(Map<String, Object> args);
    Object taskByIds(Map<String, Object> args);
    Object taskOverview(Map<String, Object> args);
    Object taskScheduled(Map<String, Object> args);
    Object taskSubscription(Map<String, Object> args);
    Object taskQueue(Map<String, Object> args);
    Object taskQueuePage(Map<String, Object> args);
    Object taskQueueRelease(Map<String, Object> args);
    Object reportCreate(Map<String, Object> args);
    Object storageReports(Map<String, Object> args);
    Object inventoryValidate(Map<String, Object> args);
    List<Map<String, Object>> validateEntries(String database, List<Map<String, Object>> entries);
    Object inventoryWrite(Map<String, Object> args);
    TaskPage page(String path, List<?> authorized, Map<String, Object> filters, long offset, int limit);
    List<String> enqueueItems(WorkerRoot root, String database, List<Map<String, Object>> items, boolean resume);
    List<String> enqueuePackages(WorkerRoot root, String database, List<Map<String, Object>> packages, boolean resume);
    List<String> enqueueRepair(Path db, List<Map<String, Object>> entries, InventoryReadApi queries, LocalMaintenance maintenance);
    List<String> subscribe(String database, String subscription, List<?> entries, Object observed);
}
