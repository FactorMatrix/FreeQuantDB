package org.freequantdb.modules.download.repository;

import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.catalog.service.MagnetEntries;
import org.freequantdb.modules.download.service.DownloadManagement;
import org.freequantdb.modules.storage.model.LocalFileEvidence;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;
import org.freequantdb.modules.storage.repository.InventoryStorage;
import org.freequantdb.modules.storage.repository.RegistryStorage;

import org.springframework.stereotype.Service;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.nio.file.Path;
import java.sql.SQLException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
/** Read task activity and manage finished history in the existing data-root database. */
@Service
public class TaskStorage implements ManagementDomain {
    private final ObjectMapper mapper;
    private final InventoryStorage inventory;
    private final DownloadQueueStorage queue;

    public TaskStorage(ObjectMapper mapper, InventoryStorage inventory) {
        this.mapper = mapper;
        this.inventory = inventory;
        this.queue = new DownloadQueueStorage(mapper);
    }

    /** Validate the complete report and enqueue every authorized repair in a single SQLite transaction. */
    @SuppressWarnings("unchecked")
    public List<String> enqueueRepair(Path db, List<Map<String,Object>> entries, InventoryQueryStorage queries,
                                      org.freequantdb.modules.storage.service.LocalMaintenance maintenance) {
        if (entries.isEmpty()) return List.of();
        return (List<String>)SqliteAccess.transaction(db.toString(),false,connection -> {
            var ids = entries.stream().map(e -> e.get("info_hash")).toList();
            var trusted = (Map<String,Object>)queries.byHash(connection,ids);
            var approved = (List<String>)maintenance.handle("repair.authorize",Map.of("rows",entries,"trusted",trusted));
            for (String id : approved) enqueue(connection,Map.of("id",id,"entry",trusted.get(id),"force",true,"kind","day"));
            return approved;
        });
    }

    public Set<String> authorized(Path database) {
        return queue.authorized(database);
    }

    @Override
    public Set<String> operations() {
        return Set.of("storage.task_activity", "storage.remove_task_history", "storage.clear_task_history",
                "storage.task_get", "storage.task_set", "storage.task_observe", "storage.task_enqueue", "storage.task_packages", "storage.task_resume", "storage.task_subscribe",
                "storage.task_list", "storage.task_by_ids", "storage.task_overview", "storage.task_scheduled",
                "storage.task_subscription", "storage.task_queue", "storage.task_queue_page", "storage.task_queue_release", "storage.report_create", "storage.reports",
                "storage.inventory_validate", "storage.inventory_write");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        if (operation.equals("storage.task_packages")) return packages(args);
        if (operation.equals("storage.task_queue_release")) {
            queue.release(args);
            return true;
        }
        if (operation.equals("storage.task_queue")) return queue.start(args);
        if (operation.equals("storage.task_queue_page")) return queue.page(args);
        boolean read = Set.of("storage.task_activity", "storage.task_get", "storage.task_list", "storage.task_by_ids",
                "storage.task_overview", "storage.task_scheduled", "storage.task_subscription", "storage.reports",
                "storage.inventory_validate")
                .contains(operation);
        if (operation.equals("storage.task_activity") && !(args.get("include_failed") instanceof Boolean))
            throw new IllegalArgumentException("Invalid task activity request");
        return SqliteAccess.transaction(args.get("path"), read, connection -> {
            if (!operation.equals("storage.task_activity")) {
                return switch (operation) {
                    case "storage.task_get" -> get(connection, args.get("id"));
                    case "storage.task_set" -> set(connection, args);
                    case "storage.task_observe" -> observe(connection, args);
                    case "storage.task_enqueue" -> enqueue(connection, args);
                    case "storage.task_resume" -> resume(connection, args);
                    case "storage.task_subscribe" -> subscribe(connection, args);
                    case "storage.inventory_validate" -> inventory.resolve(connection, entry(args)).entry();
                    case "storage.inventory_write" -> inventory.write(connection, entry(args));
                    case "storage.task_list", "storage.task_by_ids", "storage.task_overview",
                            "storage.task_scheduled", "storage.task_subscription", "storage.reports" ->
                            query(connection, operation, args);
                    case "storage.report_create" -> report(connection, args);
                    default -> changeHistory(connection, operation, args);
                };
            }
            var ids = new ArrayList<String>();
            try (var statement = connection.prepareStatement("SELECT id FROM tasks WHERE status='downloading'");
                    var rows = statement.executeQuery()) {
                while (rows.next()) ids.add(rows.getString(1));
            }
            var result = new LinkedHashMap<String, Object>();
            result.put("ids", ids);
            if (Boolean.TRUE.equals(args.get("include_failed"))) {
                try (var statement = connection.prepareStatement(
                        "SELECT count(*) FROM tasks WHERE status='failed' "
                        + "AND NOT EXISTS (SELECT 1 FROM hidden_task_history WHERE id=tasks.id)");
                        var rows = statement.executeQuery()) {
                    rows.next();
                    result.put("failed", rows.getLong(1));
                }
            }
            return result;
        });
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> entry(Map<String, Object> args) {
        if (!(args.get("entry") instanceof Map<?, ?> entry)) throw new IllegalArgumentException("Invalid package entry");
        return (Map<String, Object>) entry;
    }

    private Map<String, Object> record(ResultSet row) throws SQLException, com.fasterxml.jackson.core.JsonProcessingException {
        var value = new LinkedHashMap<String, Object>();
        var meta = row.getMetaData();
        for (int i = 1; i <= meta.getColumnCount(); i++) {
            String name = meta.getColumnLabel(i);
            Object data = row.getObject(i);
            if ((name.equals("body") || name.equals("metrics")) && data != null)
                data = mapper.readValue(data.toString(), Object.class);
            value.put(name, data);
        }
        return value;
    }

    private Object get(Connection connection, Object id) throws SQLException, com.fasterxml.jackson.core.JsonProcessingException {
        try (var statement = connection.prepareStatement("SELECT * FROM tasks WHERE id=?")) {
            statement.setObject(1, id);
            try (var rows = statement.executeQuery()) { return rows.next() ? record(rows) : null; }
        }
    }

    @SuppressWarnings("unchecked")
    private Object observe(Connection connection, Map<String, Object> args)
            throws SQLException, com.fasterxml.jackson.core.JsonProcessingException {
        var observations = new LinkedHashMap<String, Map<String, Object>>();
        for (var row : (List<Map<String, Object>>) args.get("rows")) {
            observations.put((String) row.get("id"), row);
        }
        if (observations.isEmpty()) return List.of();
        double timeout = ((Number) args.get("peer_timeout")).doubleValue();
        var decisions = new ArrayList<Map<String, Object>>();
        var visible = new ArrayList<String>();
        try (var select = connection.prepareStatement("""
                SELECT t.id, t.status, t.progress, json_extract(t.metrics,'$.downloaded')
                FROM json_each(?) AS observed CROSS JOIN tasks AS t ON t.id=observed.value
                ORDER BY observed.key
                """); var update = connection.prepareStatement("""
                UPDATE tasks SET progress=?, metrics=?, status=coalesce(?,status),
                                 reason=CASE WHEN ? THEN ? ELSE reason END, updated_at=? WHERE id=?
                """)) {
            select.setString(1, mapper.writeValueAsString(observations.keySet()));
            try (var tasks = select.executeQuery()) {
                while (tasks.next()) {
                    String priorStatus = tasks.getString(2);
                    if (priorStatus == null || !DownloadManagement.activeStates().contains(priorStatus)) continue;
                    String id = tasks.getString(1);
                    var row = observations.get(id);
                    var decision = DownloadManagement.observe(row, timeout, tasks.getDouble(3), tasks.getLong(4));
                    boolean accepted = "accepted".equals(decision.get("stage"));
                    String status = (String) decision.get("status");
                    update.setDouble(1, ((Number) decision.getOrDefault("progress", row.get("progress"))).doubleValue());
                    update.setString(2, mapper.writeValueAsString(row.get("metrics")));
                    update.setString(3, status);
                    update.setBoolean(4, accepted || decision.containsKey("reason"));
                    update.setString(5, (String) decision.get("reason"));
                    update.setString(6, SqliteAccess.now());
                    update.setString(7, id);
                    update.addBatch();
                    if (status != null) visible.add(id);
                    if (decision.containsKey("retry") || decision.containsKey("stage")
                            || Boolean.TRUE.equals(decision.get("receiving")) || Boolean.TRUE.equals(decision.get("advance"))) {
                        decisions.add(decision);
                    }
                }
            }
            update.executeBatch();
        }
        if (!visible.isEmpty()) {
            try (var show = connection.prepareStatement(
                    "DELETE FROM hidden_task_history WHERE id IN (SELECT value FROM json_each(?))")) {
                show.setString(1, mapper.writeValueAsString(visible));
                show.executeUpdate();
            }
        }
        return decisions;
    }

    private Object query(Connection connection, String operation, Map<String, Object> args)
            throws SQLException, com.fasterxml.jackson.core.JsonProcessingException {
        String sql;
        var parameters = new ArrayList<Object>();
        switch (operation) {
            case "storage.task_list" -> {
                var predicates = new ArrayList<String>();
                if (args.get("status") != null) {
                    predicates.add("status=?");
                    parameters.add(args.get("status"));
                }
                if (Boolean.TRUE.equals(args.get("visible_only")))
                    predicates.add("NOT EXISTS (SELECT 1 FROM hidden_task_history WHERE id=tasks.id)");
                sql = "SELECT * FROM tasks" + (predicates.isEmpty() ? "" : " WHERE " + String.join(" AND ", predicates))
                        + " ORDER BY updated_at " + (Boolean.TRUE.equals(args.get("newest_first")) ? "DESC" : "ASC") + ",id";
            }
            case "storage.task_by_ids" -> {
                sql = "SELECT * FROM tasks WHERE id IN (SELECT value FROM json_each(?))";
                parameters.add(mapper.writeValueAsString(args.get("ids")));
            }
            case "storage.task_overview" -> {
                sql = "SELECT t.*, h.id IS NULL AS history_visible FROM tasks t "
                        + "LEFT JOIN hidden_task_history h ON h.id=t.id "
                        + "WHERE h.id IS NULL OR t.id IN (SELECT value FROM json_each(?)) "
                        + "ORDER BY t.updated_at DESC,t.id";
                parameters.add(mapper.writeValueAsString(args.get("ids")));
            }
            case "storage.task_scheduled" -> {
                sql = "SELECT t.id,t.status,t.next_retry FROM json_each(?) AS a "
                        + "CROSS JOIN tasks AS t ON t.id=a.value "
                        + "WHERE t.status IN (SELECT value FROM json_each(?)) "
                        + (Boolean.TRUE.equals(args.get("first_only")) ? "LIMIT 1" : "ORDER BY t.updated_at,t.id");
                parameters.add(mapper.writeValueAsString(args.get("ids")));
                parameters.add(mapper.writeValueAsString(args.get("states")));
            }
            case "storage.task_subscription" -> {
                sql = "SELECT * FROM tasks WHERE status IN (SELECT value FROM json_each(?)) "
                        + "AND json_extract(body,'$.subscription_id')=?";
                parameters.add(mapper.writeValueAsString(args.get("states")));
                parameters.add(args.get("id"));
            }
            case "storage.reports" -> sql = "SELECT * FROM reports ORDER BY id DESC LIMIT 50";
            default -> throw new IllegalArgumentException("Invalid task query");
        }
        var result = new ArrayList<Map<String, Object>>();
        try (var statement = connection.prepareStatement(sql)) {
            for (int i = 0; i < parameters.size(); i++) statement.setObject(i + 1, parameters.get(i));
            try (var rows = statement.executeQuery()) {
                while (rows.next()) result.add(record(rows));
            }
        }
        return result;
    }

    private Object report(Connection connection, Map<String, Object> args)
            throws SQLException, com.fasterxml.jackson.core.JsonProcessingException {
        try (var statement = connection.prepareStatement("INSERT INTO reports(created_at,body) VALUES(?,?) RETURNING id")) {
            statement.setString(1, SqliteAccess.now());
            statement.setString(2, mapper.writeValueAsString(args.get("body")));
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw new SQLException("Report ID was not returned");
                return rows.getLong(1);
            }
        }
    }

    /** Keep inventory revisions and the entire user selection in a single transaction. */
    @SuppressWarnings("unchecked")
    private Object packages(Map<String,Object> args) {
        var root = new WorkerRoot(Path.of((String)args.get("root")));
        String database = (String)args.get("path");
        root.requireDatabase(Path.of(database));
        var entries = new ArrayList<Map<String,Object>>();
        for (var item : (List<Map<String,Object>>)args.get("items")) {
            if (Set.of("ready", "no_magnet").contains(item.get("action"))) continue;
            var pkg = (Map<String,Object>)item.get("package");
            var entry = MagnetEntries.fromPackage(pkg);
            try {
                LocalFileEvidence.checked(root.checked(), (String)entry.get("file"));
            } catch (java.io.IOException e) {
                throw new IllegalArgumentException("Cannot validate package path", e);
            }
            entries.add(entry);
        }
        if (entries.isEmpty()) return List.of();
        root.checked();
        return SqliteAccess.transaction(database,false,connection -> {
            var ids = new ArrayList<String>();
            for (var entry : entries) {
                var resolved = inventory.write(connection,entry);
                String id = (String)resolved.get("info_hash");
                var old = (Map<?,?>)get(connection,id);
                boolean force = old != null && (Set.of("complete","failed","cancelled").contains(old.get("status"))
                        || "paused".equals(old.get("status")) && Boolean.TRUE.equals(args.get("resume")));
                enqueue(connection,Map.of("id",id,"entry",resolved,"force",force,"kind","day"));
                ids.add(id);
            }
            root.checked();
            return ids;
        });
    }

    private Object enqueue(Connection connection, Map<String, Object> args)
            throws SQLException, com.fasterxml.jackson.core.JsonProcessingException {
        String id = (String) args.get("id");
        var body = new LinkedHashMap<String, Object>();
        body.put("kind", args.get("kind"));
        body.put("entry", args.get("entry"));
        try (var statement = connection.prepareStatement(
                "INSERT OR IGNORE INTO tasks(id,body,status,updated_at) VALUES(?,?,'queued',?)")) {
            statement.setString(1, id);
            statement.setString(2, mapper.writeValueAsString(body));
            statement.setString(3, SqliteAccess.now());
            statement.executeUpdate();
        }
        if (Boolean.TRUE.equals(args.get("force"))) {
            try (var statement = connection.prepareStatement("UPDATE tasks SET status='queued',reason=NULL,progress=0,"
                    + "attempts=0,next_retry=0,updated_at=? WHERE id=?")) {
                statement.setString(1, SqliteAccess.now());
                statement.setString(2, id);
                statement.executeUpdate();
            }
            try (var statement = connection.prepareStatement("DELETE FROM hidden_task_history WHERE id=?")) {
                statement.setString(1, id);
                statement.executeUpdate();
            }
        }
        return id;
    }

    @SuppressWarnings("unchecked")
    private Object subscribe(Connection connection, Map<String, Object> args)
            throws SQLException, com.fasterxml.jackson.core.JsonProcessingException {
        if (!(args.get("entries") instanceof java.util.List<?> entries))
            throw new IllegalArgumentException("Invalid subscription packages");
        var inserted = new ArrayList<String>();
        try (var exists = connection.prepareStatement("SELECT 1 FROM tasks WHERE id=?");
                var insert = connection.prepareStatement("INSERT INTO tasks(id,body,status,updated_at) VALUES(?,?,'queued',?)")) {
            for (Object item : entries) {
                if (!(item instanceof Map<?, ?>)) throw new IllegalArgumentException("Invalid subscription package");
                var entry = (Map<String, Object>) item;
                String identity = (String) entry.get("info_hash");
                exists.setString(1, identity);
                try (var rows = exists.executeQuery()) {
                    if (rows.next()) continue;
                }
                var resolved = inventory.write(connection, entry);
                var body = new LinkedHashMap<String, Object>();
                body.put("kind", "day");
                body.put("entry", resolved);
                body.put("origin", "subscription");
                body.put("subscription_id", args.get("subscription_id"));
                insert.setString(1, identity);
                insert.setString(2, mapper.writeValueAsString(body));
                insert.setString(3, SqliteAccess.now());
                insert.executeUpdate();
                inserted.add(identity);
            }
        }
        RegistryStorage.packageSelectionPut(connection,args.get("subscription_id"),args.get("observed"),mapper);
        return inserted;
    }

    @SuppressWarnings("unchecked")
    private Object set(Connection connection, Map<String, Object> args)
            throws SQLException, com.fasterxml.jackson.core.JsonProcessingException {
        if (!(args.get("values") instanceof Map<?, ?> raw)) throw new IllegalArgumentException("Invalid task update");
        var values = new LinkedHashMap<>((Map<String, Object>) raw);
        if (!Set.of("status", "reason", "progress", "attempts", "next_retry", "metrics").containsAll(values.keySet()))
            throw new IllegalArgumentException("Invalid task update");
        if (values.containsKey("metrics")) values.put("metrics", mapper.writeValueAsString(values.get("metrics")));
        values.put("updated_at", SqliteAccess.now());
        String assignments = String.join(",", values.keySet().stream().map(key -> key + "=?").toList());
        try (var statement = connection.prepareStatement("UPDATE tasks SET " + assignments + " WHERE id=?")) {
            int i = 1;
            for (Object value : values.values()) statement.setObject(i++, value);
            statement.setObject(i, args.get("id"));
            statement.executeUpdate();
        }
        Object status = values.get("status");
        if (values.containsKey("status") && (status == null || !DownloadManagement.finishedStates().contains(status))) {
            try (var statement = connection.prepareStatement("DELETE FROM hidden_task_history WHERE id=?")) {
                statement.setObject(1, args.get("id"));
                statement.executeUpdate();
            }
        }
        return true;
    }

    @SuppressWarnings("unchecked")
    private Object resume(Connection connection, Map<String, Object> args)
            throws SQLException, com.fasterxml.jackson.core.JsonProcessingException {
        if (!(args.get("transition") instanceof Map<?, ?> raw)) throw new IllegalArgumentException("Invalid transition");
        var transition = (Map<String, Object>) raw;
        String selected = "SELECT t.id FROM json_each(?) AS a CROSS JOIN tasks AS t ON t.id=a.value "
                + "WHERE t.status IN (SELECT value FROM json_each(?))";
        String ids = mapper.writeValueAsString(args.get("ids")), states = mapper.writeValueAsString(transition.get("from"));
        try (var statement = connection.prepareStatement("DELETE FROM hidden_task_history WHERE id IN (" + selected + ")")) {
            statement.setString(1, ids);
            statement.setString(2, states);
            statement.executeUpdate();
        }
        try (var statement = connection.prepareStatement(
                "UPDATE tasks SET status=?,reason=?,updated_at=? WHERE id IN (" + selected + ")")) {
            statement.setObject(1, transition.get("status"));
            statement.setObject(2, transition.get("reason"));
            statement.setString(3, SqliteAccess.now());
            statement.setString(4, ids);
            statement.setString(5, states);
            statement.executeUpdate();
        }
        return true;
    }

    private static Object changeHistory(java.sql.Connection connection, String operation, Map<String, Object> args)
            throws SQLException {
        if (operation.equals("storage.remove_task_history")) {
            if (!(args.get("id") instanceof String id) || id.isEmpty())
                throw new IllegalArgumentException("缺少下载任务编号。");
            String status;
            try (var statement = connection.prepareStatement("SELECT status FROM tasks WHERE id=?")) {
                statement.setString(1, id);
                try (var rows = statement.executeQuery()) {
                    if (!rows.next()) throw new IllegalArgumentException("找不到下载任务。");
                    status = rows.getString(1);
                }
            }
            if (status == null || !DownloadManagement.finishedStates().contains(status))
                throw new IllegalArgumentException("只能删除已结束的下载记录。");
            try (var statement = connection.prepareStatement("INSERT OR IGNORE INTO hidden_task_history VALUES(?)")) {
                statement.setString(1, id);
                return Map.of("removed", statement.executeUpdate());
            }
        }
        var statuses = DownloadManagement.finishedStates().stream().sorted().toList();
        String parameters = String.join(",", java.util.Collections.nCopies(statuses.size(), "?"));
        try (var statement = connection.prepareStatement(
                "INSERT OR IGNORE INTO hidden_task_history SELECT id FROM tasks WHERE status IN (" + parameters + ")")) {
            for (int i = 0; i < statuses.size(); i++) statement.setString(i + 1, statuses.get(i));
            return Map.of("removed", statement.executeUpdate());
        }
    }
}
