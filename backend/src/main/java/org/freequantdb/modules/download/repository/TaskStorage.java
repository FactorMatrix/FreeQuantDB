package org.freequantdb.modules.download.repository;

import org.freequantdb.modules.download.model.ResumeTransition;

import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.download.api.DownloadTaskApi;
import org.freequantdb.modules.download.model.MagnetEntries;
import org.freequantdb.modules.download.service.DownloadManagement;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;
import org.freequantdb.modules.storage.api.InventoryReadApi;
import org.freequantdb.modules.storage.api.InventoryWriteApi;

import org.springframework.beans.factory.annotation.Autowired;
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
public class TaskStorage implements DownloadTaskApi {
    private final ObjectMapper mapper;
    private final InventoryWriteApi inventory;
    private final DatasetRegistryApi registry;
    private final DownloadQueueStorage queue;

    public TaskStorage(ObjectMapper mapper, InventoryWriteApi inventory) {
        this(mapper, inventory, null);
    }

    @Autowired
    public TaskStorage(ObjectMapper mapper, InventoryWriteApi inventory, DatasetRegistryApi registry) {
        this.mapper = mapper;
        this.inventory = inventory;
        this.registry = registry;
        this.queue = new DownloadQueueStorage(mapper);
    }

    /** Validate the complete report and enqueue every authorized repair in a single SQLite transaction. */
    @Override
    @SuppressWarnings("unchecked")
    public List<String> enqueueRepair(Path db, List<Map<String,Object>> entries, InventoryReadApi queries,
                                      org.freequantdb.modules.download.service.LocalMaintenance maintenance) {
        if (entries.isEmpty()) return List.of();
        return (List<String>)SqliteAccess.transaction(db.toString(),false,connection -> {
            var ids = entries.stream().map(e -> e.get("info_hash")).toList();
            var trusted = (Map<String,Object>)queries.byHash(connection,ids);
            var approved = (List<String>)maintenance.repairAuthorize(Map.of("rows",entries,"trusted",trusted));
            for (String id : approved) enqueue(connection,id,trusted.get(id),true,"day");
            return approved;
        });
    }

    public Set<String> authorized(Path database) {
        return queue.authorized(database);
    }

    @SdkOperation("storage.task_activity")
    public Object taskActivity(Map<String, Object> args) {
        if (!(args.get("include_failed") instanceof Boolean))
            throw new IllegalArgumentException("Invalid task activity request");
        return SqliteAccess.transaction(args.get("path"), true, connection -> {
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

    @SdkOperation("storage.remove_task_history")
    public Object removeTaskHistory(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false,
                connection -> changeHistory(connection, true, args));
    }

    @SdkOperation("storage.clear_task_history")
    public Object clearTaskHistory(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false,
                connection -> changeHistory(connection, false, args));
    }

    @SdkOperation("storage.task_get")
    public Object taskGet(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> get(connection, args.get("id")));
    }

    @SdkOperation("storage.task_set")
    public Object taskSet(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false,
                connection -> set(connection, args));
    }

    @SdkOperation("storage.task_observe")
    public Object taskObserve(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false,
                connection -> observe(connection, args));
    }

    @SdkOperation("storage.task_enqueue")
    public Object taskEnqueue(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false,
                connection -> enqueue(connection,(String)args.get("id"),args.get("entry"),
                        Boolean.TRUE.equals(args.get("force")), (String)args.get("kind")));
    }

    @SuppressWarnings("unchecked")
    @SdkOperation("storage.task_packages")
    public Object taskPackages(Map<String, Object> args) {
        return enqueueItems(new WorkerRoot(Path.of((String)args.get("root"))), (String)args.get("path"),
                (List<Map<String,Object>>)args.get("items"), Boolean.TRUE.equals(args.get("resume")));
    }

    public void resume(String database, List<String> ids, ResumeTransition transition) {
        SqliteAccess.transaction(database, false, connection -> resume(connection, ids, transition));
    }

    @SdkOperation("storage.task_subscribe")
    public Object taskSubscribe(Map<String, Object> args) {
        if (!(args.get("entries") instanceof List<?> entries))
            throw new IllegalArgumentException("Invalid subscription packages");
        return subscribe((String)args.get("path"),(String)args.get("subscription_id"),entries,args.get("observed"));
    }

    @SdkOperation("storage.task_list")
    public Object taskList(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> query(connection, Query.TASK_LIST, args));
    }

    @SdkOperation("storage.task_by_ids")
    public Object taskByIds(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> query(connection, Query.TASK_BY_IDS, args));
    }

    @SdkOperation("storage.task_overview")
    public Object taskOverview(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> query(connection, Query.TASK_OVERVIEW, args));
    }

    @SdkOperation("storage.task_scheduled")
    public Object taskScheduled(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> query(connection, Query.TASK_SCHEDULED, args));
    }

    public Object taskSubscription(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> query(connection, Query.TASK_SUBSCRIPTION, args));
    }

    public Object taskQueue(Map<String, Object> args) {
        return queue.start(args);
    }

    public Object taskQueuePage(Map<String, Object> args) {
        return queue.page(args);
    }

    public Object taskQueueRelease(Map<String, Object> args) {
        queue.release(args);
        return true;
    }

    @SdkOperation("storage.report_create")
    public Object reportCreate(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false,
                connection -> report(connection, args));
    }

    @SdkOperation("storage.reports")
    public Object storageReports(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> query(connection, Query.REPORTS, args));
    }

    public Object inventoryValidate(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> inventory.resolve(connection, entry(args)).entry());
    }

    /** Each preview must see the same revision snapshot across all selected packages. */
    public List<Map<String,Object>> validateEntries(String database, List<Map<String,Object>> entries) {
        if (entries.isEmpty()) return List.of();
        return SqliteAccess.transaction(database, true, connection -> {
            var resolved = new ArrayList<Map<String,Object>>(entries.size());
            for (var entry : entries) resolved.add(inventory.resolve(connection, entry).entry());
            return resolved;
        });
    }

    @SdkOperation("storage.inventory_write")
    public Object inventoryWrite(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false,
                connection -> inventory.write(connection, entry(args)));
    }

    private enum Query { TASK_LIST, TASK_BY_IDS, TASK_OVERVIEW, TASK_SCHEDULED, TASK_SUBSCRIPTION, REPORTS }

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

    private record GroupKey(String dataset, String frequency, String month) {}
    private static final class Totals {
        int count, subscriptions;
        long size, weight;
        double progress, weighted;
        boolean known = true;
        final Map<String,Integer> counts = new LinkedHashMap<>();

        void add(ResultSet row) throws SQLException {
            int amount = row.getInt("amount");
            count += amount;
            counts.put(row.getString("state"), amount);
            subscriptions += row.getInt("subscriptions");
            progress += row.getDouble("fractions");
            known &= amount == row.getInt("sized");
            weight += row.getLong("weight");
            size += row.getLong("bytes_total");
            weighted += row.getDouble("weighted");
        }

        Map<String,Object> report(GroupKey key) {
            var result = new LinkedHashMap<String,Object>();
            result.put("dataset",key.dataset());
            result.put("frequency",key.frequency());
            result.put("month",key.month());
            result.put("total",count);
            result.put("subscription_tasks",subscriptions);
            result.put("counts",counts);
            result.put("size",known ? size : null);
            result.put("progress",known ? weighted / weight : progress / count);
            return result;
        }
    }

    /** Aggregate scalar columns and page full JSON in the same SQLite snapshot. */
    public TaskPage page(String path, List<?> authorized, Map<String,Object> filters, long offset, int limit) {
        return SqliteAccess.transaction(path, true, connection -> {
            var parameters = new ArrayList<Object>();
            parameters.add(mapper.writeValueAsString(DownloadManagement.workStates()));
            parameters.add(mapper.writeValueAsString(authorized));
            String sql = """
                    WITH visible AS (
                        SELECT id,updated_at,progress,
                            CASE WHEN status IN (SELECT value FROM json_each(?))
                                AND id NOT IN (SELECT value FROM json_each(?)) THEN 'paused' ELSE status END AS state,
                            json_extract(body,'$.entry.scope') AS scope,
                            json_extract(body,'$.entry.dataset') AS dataset,
                            json_extract(body,'$.entry.frequency') AS frequency,
                            json_extract(body,'$.origin') AS origin,
                            coalesce(json_extract(body,'$.entry.size'),json_extract(metrics,'$.native_size')) AS bytes,
                            CASE WHEN json_extract(body,'$.entry.period_kind')='year'
                                THEN json_extract(body,'$.entry.period')
                                ELSE coalesce(nullif(substr(json_extract(body,'$.entry.trading_date'),1,7),''),'—') END AS period
                        FROM tasks WHERE NOT EXISTS (SELECT 1 FROM hidden_task_history h WHERE h.id=tasks.id)
                    ), selected AS (SELECT * FROM visible WHERE 1
                    """;
            for (String field : List.of("scope","dataset","frequency","status","exact_month","month")) {
                if (!(filters.get(field) instanceof String value) || value.isEmpty()) continue;
                sql += switch (field) {
                    case "scope" -> " AND (scope=? OR (scope IS NULL AND (CASE WHEN frequency IS NULL OR frequency='' THEN dataset ELSE dataset || '/' || frequency END)=?))";
                    case "dataset" -> " AND dataset=?";
                    case "frequency" -> " AND frequency=?";
                    case "status" -> " AND state=?";
                    case "exact_month" -> " AND period=?";
                    default -> " AND instr(period,?)=1";
                };
                parameters.add(value);
                if ("scope".equals(field)) parameters.add(value);
            }
            if ("active".equals(filters.get("status_group"))) {
                sql += " AND state NOT IN (SELECT value FROM json_each(?))";
                parameters.add(mapper.writeValueAsString(DownloadManagement.finishedStates()));
            }
            sql += ") ";
            var groups = new LinkedHashMap<GroupKey,Totals>();
            var counts = new LinkedHashMap<String,Integer>();
            int total = 0;
            // Preserve first-seen group order without shipping every task across JDBC.
            try (var query = connection.prepareStatement(sql + """
                    , ranked AS (
                        SELECT *, row_number() OVER (ORDER BY updated_at DESC,id) AS position FROM selected
                    )
                    SELECT dataset, frequency, period, state, count(*) AS amount,
                           sum(origin='subscription') AS subscriptions, count(bytes) AS sized,
                           sum(bytes) AS bytes_total, sum(max(1,bytes)) AS weight,
                           sum(progress) AS fractions, sum(progress * max(1,bytes)) AS weighted
                    FROM ranked GROUP BY dataset, frequency, period, state ORDER BY min(position)
                    """)) {
                for (int i=0; i<parameters.size(); i++) query.setObject(i+1,parameters.get(i));
                try (var rows = query.executeQuery()) {
                    while (rows.next()) {
                        var key = new GroupKey(rows.getString("dataset"), rows.getString("frequency"), rows.getString("period"));
                        groups.computeIfAbsent(key, ignored -> new Totals()).add(rows);
                        int amount = rows.getInt("amount");
                        counts.merge(rows.getString("state"),amount,Integer::sum);
                        total += amount;
                    }
                }
            }
            var items = new ArrayList<Map<String,Object>>();
            if (offset < total) {
                try (var query = connection.prepareStatement(sql + """
                        SELECT * FROM tasks WHERE id IN (SELECT id FROM selected ORDER BY updated_at DESC,id LIMIT ? OFFSET ?)
                        ORDER BY updated_at DESC,id
                        """)) {
                    parameters.add(limit);
                    parameters.add(offset);
                    for (int i=0; i<parameters.size(); i++) query.setObject(i+1,parameters.get(i));
                    try (var rows = query.executeQuery()) {
                        while (rows.next()) items.add(record(rows));
                    }
                }
            }
            return new TaskPage(items,groups.entrySet().stream().map(g -> g.getValue().report(g.getKey())).toList(),counts,total);
        });
    }

    private Object query(Connection connection, Query operation, Map<String, Object> args)
            throws SQLException, com.fasterxml.jackson.core.JsonProcessingException {
        String sql;
        var parameters = new ArrayList<Object>();
        switch (operation) {
            case TASK_LIST -> {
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
            case TASK_BY_IDS -> {
                sql = "SELECT * FROM tasks WHERE id IN (SELECT value FROM json_each(?))";
                parameters.add(mapper.writeValueAsString(args.get("ids")));
            }
            case TASK_OVERVIEW -> {
                sql = "SELECT t.*, h.id IS NULL AS history_visible FROM tasks t "
                        + "LEFT JOIN hidden_task_history h ON h.id=t.id "
                        + "WHERE h.id IS NULL OR t.id IN (SELECT value FROM json_each(?)) "
                        + "ORDER BY t.updated_at DESC,t.id";
                parameters.add(mapper.writeValueAsString(args.get("ids")));
            }
            case TASK_SCHEDULED -> {
                sql = "SELECT t.id,t.status,t.next_retry FROM json_each(?) AS a "
                        + "CROSS JOIN tasks AS t ON t.id=a.value "
                        + "WHERE t.status IN (SELECT value FROM json_each(?)) "
                        + (Boolean.TRUE.equals(args.get("first_only")) ? "LIMIT 1" : "ORDER BY t.updated_at,t.id");
                parameters.add(mapper.writeValueAsString(args.get("ids")));
                parameters.add(mapper.writeValueAsString(args.get("states")));
            }
            case TASK_SUBSCRIPTION -> {
                sql = "SELECT * FROM tasks WHERE status IN (SELECT value FROM json_each(?)) "
                        + "AND json_extract(body,'$.subscription_id')=?";
                parameters.add(mapper.writeValueAsString(args.get("states")));
                parameters.add(args.get("id"));
            }
            case REPORTS -> sql = "SELECT * FROM reports ORDER BY id DESC LIMIT 50";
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

    @SuppressWarnings("unchecked")
    public List<String> enqueueItems(WorkerRoot root, String database, List<Map<String,Object>> items, boolean resume) {
        var packages = items.stream().filter(item -> !Set.of("ready","no_magnet").contains(item.get("action")))
                .map(item -> (Map<String,Object>)item.get("package")).toList();
        return enqueuePackages(root,database,packages,resume);
    }

    /** Keep inventory revisions and the entire user selection in a single transaction. */
    public List<String> enqueuePackages(WorkerRoot root, String database, List<Map<String,Object>> packages, boolean resume) {
        root.requireDatabase(Path.of(database));
        var entries = new ArrayList<Map<String,Object>>();
        for (var pkg : packages) {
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
                        || "paused".equals(old.get("status")) && resume);
                enqueue(connection,id,resolved,force,"day");
                ids.add(id);
            }
            root.checked();
            return ids;
        });
    }

    private String enqueue(Connection connection, String id, Object entry, boolean force, String kind)
            throws SQLException, com.fasterxml.jackson.core.JsonProcessingException {
        var body = new LinkedHashMap<String,Object>();
        body.put("kind",kind);
        body.put("entry",entry);
        try (var statement = connection.prepareStatement(
                "INSERT OR IGNORE INTO tasks(id,body,status,updated_at) VALUES(?,?,'queued',?)")) {
            statement.setString(1, id);
            statement.setString(2, mapper.writeValueAsString(body));
            statement.setString(3, SqliteAccess.now());
            statement.executeUpdate();
        }
        if (force) {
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

    public List<String> subscribe(String database, String subscription, List<?> entries, Object observed) {
        return SqliteAccess.transaction(database, false, connection -> subscribe(connection,subscription,entries,observed));
    }

    @SuppressWarnings("unchecked")
    private List<String> subscribe(Connection connection, String subscription, List<?> entries, Object observed)
            throws SQLException, com.fasterxml.jackson.core.JsonProcessingException {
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
                body.put("subscription_id", subscription);
                insert.setString(1, identity);
                insert.setString(2, mapper.writeValueAsString(body));
                insert.setString(3, SqliteAccess.now());
                insert.executeUpdate();
                inserted.add(identity);
            }
        }
        if (registry != null) registry.putPackageSelection(connection, subscription, observed, mapper);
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
        if ("complete".equals(status)) {
            cancelSuperseded(connection, String.valueOf(args.get("id")), String.valueOf(values.get("updated_at")));
        }
        return true;
    }

    /** Cancel stale unfinished tasks for the same (dataset, frequency, period) once a newer info_hash completes. */
    private static void cancelSuperseded(Connection connection, String completedId, String now) throws SQLException {
        String dataset = null, frequency = null, period = null;
        try (var select = connection.prepareStatement(
                "SELECT json_extract(body,'$.entry.dataset'), json_extract(body,'$.entry.frequency'), "
                        + "json_extract(body,'$.entry.period') FROM tasks WHERE id=?")) {
            select.setString(1, completedId);
            try (var row = select.executeQuery()) {
                if (!row.next()) return;
                dataset = row.getString(1);
                frequency = row.getString(2);
                period = row.getString(3);
            }
        }
        if (dataset == null || frequency == null || period == null) return;
        try (var cancel = connection.prepareStatement(
                "UPDATE tasks SET status='cancelled', reason='superseded', next_retry=NULL, updated_at=? "
                        + "WHERE id<>? AND status IN ('queued','retry_wait','waiting_metadata_peers','waiting_peers') "
                        + "AND json_extract(body,'$.entry.dataset')=? "
                        + "AND json_extract(body,'$.entry.frequency')=? "
                        + "AND json_extract(body,'$.entry.period')=?")) {
            cancel.setString(1, now);
            cancel.setString(2, completedId);
            cancel.setString(3, dataset);
            cancel.setString(4, frequency);
            cancel.setString(5, period);
            cancel.executeUpdate();
        }
    }

    private int resume(Connection connection, List<String> taskIds, ResumeTransition transition)
            throws SQLException, com.fasterxml.jackson.core.JsonProcessingException {
        String selected = "SELECT t.id FROM json_each(?) AS a CROSS JOIN tasks AS t ON t.id=a.value "
                + "WHERE t.status IN (SELECT value FROM json_each(?))";
        String ids = mapper.writeValueAsString(taskIds), states = mapper.writeValueAsString(transition.from());
        try (var statement = connection.prepareStatement("DELETE FROM hidden_task_history WHERE id IN (" + selected + ")")) {
            statement.setString(1, ids);
            statement.setString(2, states);
            statement.executeUpdate();
        }
        try (var statement = connection.prepareStatement(
                "UPDATE tasks SET status=?,reason=?,updated_at=? WHERE id IN (" + selected + ")")) {
            statement.setObject(1, transition.status());
            statement.setObject(2, transition.reason());
            statement.setString(3, SqliteAccess.now());
            statement.setString(4, ids);
            statement.setString(5, states);
            return statement.executeUpdate();
        }
    }

    private static Object changeHistory(java.sql.Connection connection, boolean single, Map<String, Object> args)
            throws SQLException {
        if (single) {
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
