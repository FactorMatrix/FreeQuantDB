package org.freequantdb.modules.jobs;

import org.freequantdb.infrastructure.sqlite.SqliteAccess;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Repository;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Collection;

/** Durable background job records, with atomic state transitions. */
@Repository
public class JobStorage {
    private final ObjectMapper mapper;
    public JobStorage(ObjectMapper mapper) { this.mapper = mapper; }

    private static final int INLINE_PAYLOAD_LIMIT = 8192;

    public record Pending(String id, String kind) {}
    public record Submission(String id, String kind, String owner, Map<String,Object> payload) {}
    public record Page(List<Map<String,Object>> jobs, int total, int offset, int limit) {}

    public boolean initialize(String path) {
        return SqliteAccess.transaction(path, false, connection -> initialize(connection));
    }

    private boolean initialize(Connection connection) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS service_jobs("
                    + "id TEXT PRIMARY KEY,kind TEXT,args TEXT,status TEXT,progress REAL,"
                    + "detail TEXT,result TEXT,error TEXT,created_at TEXT,updated_at TEXT)");
            statement.execute("CREATE INDEX IF NOT EXISTS service_jobs_status_created ON service_jobs(status,created_at)");
            statement.execute("CREATE INDEX IF NOT EXISTS service_jobs_created ON service_jobs(created_at DESC)");
            statement.execute("CREATE TABLE IF NOT EXISTS service_job_owners(owner TEXT NOT NULL,id TEXT NOT NULL,"
                    + "PRIMARY KEY(owner,id))");
        }
        return true;
    }

    public List<Pending> queued(String path, Collection<String> authorized, Collection<String> active) {
        return SqliteAccess.transaction(path, true, connection -> queued(connection, authorized, active));
    }

    private List<Pending> queued(Connection connection, Collection<String> authorized, Collection<String> active) throws SQLException, JsonProcessingException {
        var result = new ArrayList<Pending>();
        try (var statement = connection.prepareStatement("SELECT id,kind FROM service_jobs WHERE status='queued' "
                + "AND id IN (SELECT value FROM json_each(?)) AND id NOT IN (SELECT value FROM json_each(?)) ORDER BY created_at")) {
            statement.setString(1, mapper.writeValueAsString(authorized));
            statement.setString(2, mapper.writeValueAsString(active));
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    result.add(new Pending(rows.getString("id"), rows.getString("kind")));
                }
            }
        }
        return result;
    }

    public boolean create(String path, Submission job) {
        return SqliteAccess.transaction(path, false, connection -> create(connection, job));
    }

    private boolean create(Connection connection, Submission job) throws SQLException, JsonProcessingException {
        try (var statement = connection.prepareStatement(
                "INSERT INTO service_jobs VALUES(?,?,?,'queued',0,NULL,NULL,NULL,?,?)")) {
            statement.setObject(1, job.id()); statement.setObject(2, job.kind());
            statement.setString(3, mapper.writeValueAsString(job.payload()));
            statement.setString(4, SqliteAccess.now());
            statement.setString(5, SqliteAccess.now());
            statement.executeUpdate();
        }
        if (job.owner() != null) {
            try (var statement = connection.prepareStatement("INSERT INTO service_job_owners(owner,id) VALUES(?,?)")) {
                statement.setObject(1, job.owner()); statement.setObject(2, job.id());
                statement.executeUpdate();
            }
        }
        return true;
    }

    public boolean ownerRunning(String path, Collection<String> ids) {
        return SqliteAccess.transaction(path, true, connection -> ownerRunning(connection, ids));
    }

    private boolean ownerRunning(Connection connection, Collection<String> ids) throws SQLException, JsonProcessingException {
        try (var statement = connection.prepareStatement("SELECT 1 FROM service_jobs WHERE status='running' "
                + "AND id IN (SELECT value FROM json_each(?)) LIMIT 1")) {
            statement.setString(1, mapper.writeValueAsString(ids));
            try (var rows = statement.executeQuery()) { return rows.next(); }
        }
    }

    public boolean forgetOwner(String path, String owner) {
        return SqliteAccess.transaction(path, false, connection -> forgetOwner(connection, owner));
    }

    private boolean forgetOwner(Connection connection, String owner) throws SQLException {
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

    public Map<String,Object> get(String path, String id) {
        return SqliteAccess.transaction(path, true, connection -> get(connection, id));
    }

    private Map<String,Object> get(Connection connection, String id) throws SQLException, JsonProcessingException {
        try (var statement = connection.prepareStatement("SELECT * FROM service_jobs WHERE id=?")) {
            statement.setObject(1, id);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw new IllegalArgumentException("Unknown service job");
                return record(rows);
            }
        }
    }

    public List<Map<String,Object>> recent(String path) {
        return SqliteAccess.transaction(path, true, connection -> recent(connection));
    }

    public Page recentPage(String path, int offset, int limit) {
        int boundedLimit = Math.max(1, Math.min(50, limit));
        int boundedOffset = Math.max(0, offset);
        return SqliteAccess.transaction(path, true, connection -> recentPage(connection, boundedOffset, boundedLimit));
    }

    private List<Map<String,Object>> recent(Connection connection) throws SQLException, JsonProcessingException {
        var result = new ArrayList<Map<String, Object>>();
        try (var statement = connection.prepareStatement("SELECT * FROM service_jobs ORDER BY created_at DESC LIMIT 50");
                var rows = statement.executeQuery()) {
            while (rows.next()) result.add(record(rows));
        }
        return result;
    }

    private Page recentPage(Connection connection, int offset, int limit) throws SQLException, JsonProcessingException {
        int total = 0;
        try (var count = connection.prepareStatement("SELECT COUNT(*) FROM service_jobs");
                var rows = count.executeQuery()) {
            if (rows.next()) total = rows.getInt(1);
        }
        int effectiveOffset = total == 0 ? 0 : Math.min(offset, Math.max(0, ((total - 1) / limit) * limit));
        var result = new ArrayList<Map<String, Object>>();
        try (var statement = connection.prepareStatement("""
                SELECT id, kind, status, progress, detail, error, created_at, updated_at,
                       CASE WHEN length(args) <= ? THEN args ELSE NULL END AS args,
                       CASE WHEN length(result) <= ? THEN result ELSE NULL END AS result,
                       COALESCE(length(args), 0) AS args_bytes,
                       COALESCE(length(result), 0) AS result_bytes
                FROM service_jobs ORDER BY created_at DESC LIMIT ? OFFSET ?
                """)) {
            statement.setInt(1, INLINE_PAYLOAD_LIMIT);
            statement.setInt(2, INLINE_PAYLOAD_LIMIT);
            statement.setInt(3, limit);
            statement.setInt(4, effectiveOffset);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    var item = new LinkedHashMap<String, Object>();
                    item.put("id", rows.getString("id"));
                    item.put("kind", rows.getString("kind"));
                    item.put("status", rows.getString("status"));
                    item.put("progress", rows.getObject("progress"));
                    item.put("detail", rows.getString("detail"));
                    item.put("error", rows.getString("error"));
                    item.put("created_at", rows.getString("created_at"));
                    item.put("updated_at", rows.getString("updated_at"));
                    String argsRaw = rows.getString("args");
                    int argsBytes = rows.getInt("args_bytes");
                    item.put("args", argsRaw == null ? null : mapper.readValue(argsRaw, Object.class));
                    if (argsRaw == null && argsBytes > INLINE_PAYLOAD_LIMIT) {
                        item.put("args_omitted", true);
                        item.put("args_bytes", argsBytes);
                    }
                    String resultRaw = rows.getString("result");
                    int resultBytes = rows.getInt("result_bytes");
                    if (resultRaw != null && resultRaw.isEmpty()) resultRaw = null;
                    item.put("result", resultRaw == null ? null : mapper.readValue(resultRaw, Object.class));
                    if (resultRaw == null && resultBytes > INLINE_PAYLOAD_LIMIT) {
                        item.put("result_omitted", true);
                        item.put("result_bytes", resultBytes);
                    }
                    result.add(item);
                }
            }
        }
        return new Page(result, total, effectiveOffset, limit);
    }

    boolean update(String path, String id, JobChange change) {
        return SqliteAccess.transaction(path, false, connection -> {
            try (var statement = connection.prepareStatement("""
                    UPDATE service_jobs SET status=COALESCE(?,status), progress=COALESCE(?,progress),
                        detail=COALESCE(?,detail), result=COALESCE(?,result), error=COALESCE(?,error), updated_at=?
                    WHERE id=? AND status IN (SELECT value FROM json_each(?))
                    """)) {
                statement.setString(1, change.action().status);
                statement.setObject(2, change.progress());
                statement.setString(3, change.detail());
                statement.setString(4, change.result());
                statement.setString(5, change.error());
                statement.setString(6, SqliteAccess.now());
                statement.setString(7, id);
                statement.setString(8, mapper.writeValueAsString(change.action().predecessors));
                return statement.executeUpdate() == 1;
            }
        });
    }
}
