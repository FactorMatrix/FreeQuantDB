package org.freequantdb.core.storage;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.freequantdb.core.catalog.InventoryRevisions;
import org.freequantdb.core.management.ManagementDomain;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Read and select package identities within one consistent SQLite snapshot. */
@Service
public class InventoryQueryStorage implements ManagementDomain {
    private final ObjectMapper mapper;
    private final InventoryRevisions revisions;

    public InventoryQueryStorage(ObjectMapper mapper, InventoryRevisions revisions) {
        this.mapper = mapper;
        this.revisions = revisions;
    }

    @Override public Set<String> operations() {
        return Set.of("inventory.entries", "inventory.by_hash", "inventory.day_facts", "inventory.verified");
    }

    @Override public Object handle(String operation, Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true, connection -> switch (operation) {
            case "inventory.entries" -> entries(connection, args);
            case "inventory.by_hash" -> byHash(connection, args.get("ids"));
            case "inventory.day_facts" -> dayFacts(connection, args);
            case "inventory.verified" -> verified(connection, args.get("id"));
            default -> throw new IllegalArgumentException("Unknown inventory query");
        });
    }

    @SuppressWarnings("unchecked")
    private Object entries(Connection connection, Map<String, Object> args) throws SQLException, JsonProcessingException {
        var sql = new StringBuilder("SELECT hash,dataset,frequency,day,version AS slot,"
                + "COALESCE(json_extract(body,'$.start_date'),'') AS start,"
                + "COALESCE(json_extract(body,'$.end_date'),'') AS end FROM entries WHERE 1=1");
        var values = new ArrayList<Object>();
        for (String column : List.of("dataset", "frequency", "day")) {
            if (args.get(column) != null && !args.get(column).equals("")) {
                sql.append(" AND ").append(column).append("=?");
                values.add(args.get(column));
            }
        }
        var rows = new ArrayList<Map<String, Object>>();
        try (var statement = connection.prepareStatement(sql.toString())) {
            for (int i = 0; i < values.size(); i++) statement.setObject(i + 1, values.get(i));
            try (var result = statement.executeQuery()) {
                while (result.next()) {
                    var row = new LinkedHashMap<String, Object>();
                    for (String key : List.of("hash", "dataset", "frequency", "day", "slot", "start", "end"))
                        row.put(key, result.getObject(key));
                    rows.add(row);
                }
            }
        }
        if (rows.isEmpty()) return List.of();
        var params = new LinkedHashMap<String, Object>();
        params.put("entries", rows); params.put("first", args.get("first"));
        params.put("last", args.get("last")); params.put("latest", args.get("latest"));
        var positions = (List<Integer>) revisions.handle("inventory.select", params);
        var ids = positions.stream().map(position -> rows.get(position).get("hash")).toList();
        var bodies = (Map<String, Object>) byHash(connection, ids);
        return ids.stream().map(bodies::get).toList();
    }

    private Object byHash(Connection connection, Object ids) throws SQLException, JsonProcessingException {
        if (!(ids instanceof List<?>)) throw new IllegalArgumentException("Invalid package identities");
        var result = new LinkedHashMap<String, Object>();
        try (var statement = connection.prepareStatement(
                "SELECT hash,body FROM entries WHERE hash IN (SELECT value FROM json_each(?))")) {
            statement.setString(1, mapper.writeValueAsString(ids));
            try (var rows = statement.executeQuery()) {
                while (rows.next()) result.put(rows.getString(1), mapper.readValue(rows.getString(2), Object.class));
            }
        }
        return result;
    }

    private Object dayFacts(Connection connection, Map<String, Object> args) throws SQLException, JsonProcessingException {
        var result = new ArrayList<Map<String, Object>>();
        try (var statement = connection.prepareStatement("SELECT e.day,e.version AS slot,"
                + "json_extract(e.body,'$.schema_version') AS schema_version,"
                + "json_extract(e.body,'$.daily_sources.\"' || e.day || '\"') AS digest "
                + "FROM json_each(?) AS span CROSS JOIN entries AS e WHERE e.dataset=? AND e.frequency=? "
                + "AND e.day BETWEEN json_extract(span.value,'$[0]') AND json_extract(span.value,'$[1]')")) {
            statement.setString(1, mapper.writeValueAsString(args.get("spans")));
            statement.setObject(2, args.get("dataset")); statement.setObject(3, args.get("frequency"));
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    var row = new LinkedHashMap<String, Object>();
                    row.put("day", rows.getString("day")); row.put("slot", rows.getObject("slot"));
                    row.put("sparse", rows.getInt("schema_version") == 2); row.put("digest", rows.getObject("digest"));
                    result.add(row);
                }
            }
        }
        return result;
    }

    private Object verified(Connection connection, Object id) throws SQLException {
        var result = new LinkedHashMap<String, Object>();
        String sql = "SELECT v.*,CASE WHEN b.hash IS NULL THEN 'full' ELSE 'bt' END AS verification "
                + "FROM verified_versions v LEFT JOIN bt_verified_versions b ON b.hash=v.hash"
                + (id == null ? "" : " WHERE v.hash=?");
        try (var statement = connection.prepareStatement(sql)) {
            if (id != null) statement.setObject(1, id);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    var row = new LinkedHashMap<String, Object>();
                    for (String key : List.of("hash", "verified_at", "mtime_ns", "size", "verification"))
                        row.put(key, rows.getObject(key));
                    result.put(rows.getString("hash"), row);
                }
            }
        }
        return id == null ? result : result.get(id);
    }
}
