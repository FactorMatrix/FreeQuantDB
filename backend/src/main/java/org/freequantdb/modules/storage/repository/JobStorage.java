package org.freequantdb.modules.storage.repository;

import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.interfaces.sdk.JobManagement;
import org.freequantdb.interfaces.sdk.ManagementDomain;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Durable background job records, with atomic state transitions. */
@Service
public class JobStorage implements ManagementDomain {
    private static final Set<String> READS = Set.of("job.has_unfinished", "job.queued", "job.get", "job.recent", "job.owner_jobs", "job.owner_running");
    private final ObjectMapper mapper;
    private final JobManagement policy;

    public JobStorage(ObjectMapper mapper, JobManagement policy) { this.mapper = mapper; this.policy = policy; }

    @Override
    public Set<String> operations() {
        return Set.of("job.initialize", "job.has_unfinished", "job.queued", "job.create", "job.get", "job.recent", "job.update",
                "job.owner_jobs", "job.owner_running", "job.owner_forget");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), READS.contains(operation), connection -> switch (operation) {
            case "job.initialize" -> initialize(connection);
            case "job.has_unfinished" -> hasUnfinished(connection, args);
            case "job.queued" -> queued(connection, args);
            case "job.create" -> create(connection, args);
            case "job.get" -> get(connection, args.get("id"));
            case "job.recent" -> recent(connection);
            case "job.update" -> update(connection, args);
            case "job.owner_jobs" -> ownerJobs(connection, args.get("owner"));
            case "job.owner_running" -> ownerRunning(connection, args.get("ids"));
            case "job.owner_forget" -> forgetOwner(connection, args.get("owner"));
            default -> throw new IllegalArgumentException("Unknown job storage operation");
        });
    }

    private static Object initialize(Connection connection) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS service_jobs("
                    + "id TEXT PRIMARY KEY,kind TEXT,args TEXT,status TEXT,progress REAL,"
                    + "detail TEXT,result TEXT,error TEXT,created_at TEXT,updated_at TEXT)");
            statement.execute("CREATE TABLE IF NOT EXISTS service_job_owners(owner TEXT NOT NULL,id TEXT NOT NULL,"
                    + "PRIMARY KEY(owner,id))");
        }
        return true;
    }

    private Object hasUnfinished(Connection connection, Map<String, Object> args) throws SQLException, JsonProcessingException {
        try (var statement = connection.prepareStatement("SELECT 1 FROM service_jobs j WHERE status IN ('queued','running') "
                + "AND id IN (SELECT value FROM json_each(?)) "
                + "AND NOT EXISTS (SELECT 1 FROM json_each(?) WHERE value=j.kind) LIMIT 1")) {
            statement.setString(1, mapper.writeValueAsString(args.get("ids")));
            statement.setString(2, mapper.writeValueAsString(args.get("excluded")));
            try (var rows = statement.executeQuery()) { return rows.next(); }
        }
    }

    private Object queued(Connection connection, Map<String, Object> args) throws SQLException, JsonProcessingException {
        var result = new ArrayList<Map<String, Object>>();
        try (var statement = connection.prepareStatement("SELECT id,kind FROM service_jobs WHERE status='queued' "
                + "AND id IN (SELECT value FROM json_each(?)) AND id NOT IN (SELECT value FROM json_each(?)) ORDER BY created_at")) {
            statement.setString(1, mapper.writeValueAsString(args.get("authorized")));
            statement.setString(2, mapper.writeValueAsString(args.get("active")));
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    var row = new LinkedHashMap<String, Object>();
                    row.put("id", rows.getString("id"));
                    row.put("kind", rows.getString("kind"));
                    result.add(row);
                }
            }
        }
        return result;
    }

    private Object create(Connection connection, Map<String, Object> args) throws SQLException, JsonProcessingException {
        try (var statement = connection.prepareStatement(
                "INSERT INTO service_jobs VALUES(?,?,?,'queued',0,NULL,NULL,NULL,?,?)")) {
            statement.setObject(1, args.get("id")); statement.setObject(2, args.get("kind"));
            statement.setString(3, mapper.writeValueAsString(args.get("args")));
            statement.setString(4, SqliteAccess.now());
            statement.setString(5, SqliteAccess.now());
            statement.executeUpdate();
        }
        if (args.get("owner") != null) {
            try (var statement = connection.prepareStatement("INSERT INTO service_job_owners(owner,id) VALUES(?,?)")) {
                statement.setObject(1, args.get("owner")); statement.setObject(2, args.get("id"));
                statement.executeUpdate();
            }
        }
        return true;
    }

    private Object ownerJobs(Connection connection, Object owner) throws SQLException {
        var result = new ArrayList<Map<String, Object>>();
        try (var statement = connection.prepareStatement("SELECT j.id,j.status,j.kind FROM service_job_owners o "
                + "JOIN service_jobs j ON j.id=o.id WHERE o.owner=?")) {
            statement.setObject(1, owner);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    var row = new LinkedHashMap<String, Object>();
                    row.put("id", rows.getString("id")); row.put("status", rows.getString("status"));
                    row.put("kind", rows.getString("kind"));
                    result.add(row);
                }
            }
        }
        return result;
    }

    private Object ownerRunning(Connection connection, Object ids) throws SQLException, JsonProcessingException {
        try (var statement = connection.prepareStatement("SELECT 1 FROM service_jobs WHERE status='running' "
                + "AND id IN (SELECT value FROM json_each(?)) LIMIT 1")) {
            statement.setString(1, mapper.writeValueAsString(ids));
            try (var rows = statement.executeQuery()) { return rows.next(); }
        }
    }

    private Object forgetOwner(Connection connection, Object owner) throws SQLException {
        try (var statement = connection.prepareStatement("DELETE FROM service_job_owners WHERE owner=?")) {
            statement.setObject(1, owner); statement.executeUpdate();
        }
        return true;
    }

    private Map<String, Object> record(ResultSet row) throws SQLException, JsonProcessingException {
        var result = new LinkedHashMap<String, Object>();
        var meta = row.getMetaData();
        for (int i = 1; i <= meta.getColumnCount(); i++) {
            String name = meta.getColumnLabel(i);
            Object data = row.getObject(i);
            if (name.equals("result") && data != null && data.toString().isEmpty()) data = null;
            if ((name.equals("args") || name.equals("result")) && data != null)
                data = mapper.readValue(data.toString(), Object.class);
            result.put(name, data);
        }
        return result;
    }

    private Object get(Connection connection, Object id) throws SQLException, JsonProcessingException {
        try (var statement = connection.prepareStatement("SELECT * FROM service_jobs WHERE id=?")) {
            statement.setObject(1, id);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw new IllegalArgumentException("Unknown service job");
                return record(rows);
            }
        }
    }

    private Object recent(Connection connection) throws SQLException, JsonProcessingException {
        var result = new ArrayList<Map<String, Object>>();
        try (var statement = connection.prepareStatement("SELECT * FROM service_jobs ORDER BY created_at DESC LIMIT 50");
                var rows = statement.executeQuery()) {
            while (rows.next()) result.add(record(rows));
        }
        return result;
    }

    @SuppressWarnings("unchecked")
    private Object update(Connection connection, Map<String, Object> args) throws SQLException, JsonProcessingException {
        if (!(args.get("values") instanceof Map<?, ?> raw)) throw new IllegalArgumentException("Invalid job update");
        var values = new LinkedHashMap<>((Map<String, Object>) raw);
        if (!Set.of("status", "progress", "detail", "result", "error").containsAll(values.keySet()))
            throw new IllegalArgumentException("Invalid job update");
        var transitions = (Map<String, List<String>>) policy.handle("jobs.transitions", Map.of());
        Object status = values.getOrDefault("status", "");
        var permitted = status == null ? null : transitions.get(status);
        if (permitted == null || permitted.isEmpty()) throw new IllegalArgumentException("Invalid job state transition");
        values.put("updated_at", SqliteAccess.now());
        String updates = String.join(",", values.keySet().stream().map(key -> key + "=?").toList());
        try (var statement = connection.prepareStatement("UPDATE service_jobs SET " + updates
                + " WHERE id=? AND status IN (SELECT value FROM json_each(?))")) {
            int i = 1;
            for (Object value : values.values()) statement.setObject(i++, value);
            statement.setObject(i++, args.get("id"));
            statement.setString(i, mapper.writeValueAsString(permitted));
            return statement.executeUpdate() != 0;
        }
    }
}
