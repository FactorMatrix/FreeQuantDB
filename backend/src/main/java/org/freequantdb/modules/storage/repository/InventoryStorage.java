package org.freequantdb.modules.storage.repository;

import org.freequantdb.modules.catalog.model.InventoryRevisions;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Repository;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Register an immutable package identity inside the caller's SQLite transaction. */
@Repository
public class InventoryStorage {
    private final ObjectMapper mapper;
    private final InventoryRevisions revisions;
    public record Resolution(Map<String, Object> entry, Object slot) {}

    public InventoryStorage(ObjectMapper mapper, InventoryRevisions revisions) {
        this.mapper = mapper;
        this.revisions = revisions;
    }

    public static List<Object> key(Map<String, Object> entry) {
        Object kind = entry.get("period_kind");
        Object day = "day".equals(kind) ? entry.get("trading_date") : kind + ":" + entry.get("period");
        return List.of(entry.get("dataset"), entry.get("frequency"), day);
    }

    private static Map<String, Object> evidence(Map<String, Object> entry) {
        var result = new LinkedHashMap<String, Object>();
        Object kind = entry.get("period_kind");
        Object day = "day".equals(kind) ? entry.get("trading_date") : kind + ":" + entry.get("period");
        Object scope = entry.get("scope") instanceof String s && !s.isBlank() ? s : null;
        result.put("id", entry.get("info_hash"));
        result.put("key", scope != null ? List.of(scope, day) : key(entry));
        result.put("file", entry.get("file"));
        result.put("size", entry.get("size"));
        result.put("sparse", ((Number) entry.get("schema_version")).intValue() == 2);
        result.put("version", entry.get("version"));
        result.put("published_version", entry.get("published_version"));
        result.put("magnet", entry.getOrDefault("magnet", ""));
        return result;
    }

    @SuppressWarnings("unchecked")
    public Resolution resolve(Connection connection, Map<String, Object> incoming)
            throws SQLException, JsonProcessingException {
        var key = key(incoming);
        String incomingScope = incoming.get("scope") instanceof String s && !s.isBlank() ? s : null;
        var partition = new ArrayList<Map<String, Object>>();
        String querySql = incomingScope != null
                ? "SELECT hash AS id,version AS slot,json_extract(body,'$.schema_version') AS schema_version,"
                  + "json_extract(body,'$.version') AS version,json_extract(body,'$.published_version') AS published_version "
                  + "FROM entries WHERE scope=? AND day=?"
                : "SELECT hash AS id,version AS slot,json_extract(body,'$.schema_version') AS schema_version,"
                  + "json_extract(body,'$.version') AS version,json_extract(body,'$.published_version') AS published_version "
                  + "FROM entries WHERE dataset=? AND frequency=? AND day=?";
        try (var statement = connection.prepareStatement(querySql)) {
            if (incomingScope != null) {
                statement.setString(1, incomingScope);
                statement.setObject(2, key.get(2));
            } else {
                for (int i = 0; i < key.size(); i++) statement.setObject(i + 1, key.get(i));
            }
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    var row = new LinkedHashMap<String, Object>();
                    row.put("id", rows.getString("id"));
                    row.put("slot", rows.getLong("slot"));
                    row.put("version", rows.getObject("version"));
                    row.put("published_version", rows.getObject("published_version"));
                    row.put("sparse", rows.getInt("schema_version") == 2);
                    partition.add(row);
                }
            }
        }
        Map<String, Object> prior = null;
        try (var statement = connection.prepareStatement("SELECT body FROM entries WHERE hash=?")) {
            statement.setObject(1, incoming.get("info_hash"));
            try (var rows = statement.executeQuery()) {
                if (rows.next()) prior = mapper.readValue(rows.getString(1), new TypeReference<>() {});
            }
        }
        var facts = new LinkedHashMap<String, Object>();
        facts.put("incoming", evidence(incoming));
        facts.put("prior", prior == null ? null : evidence(prior));
        facts.put("partition", partition);
        if (prior != null && ((Number) prior.get("schema_version")).intValue() != 2
                && ((Number) incoming.get("schema_version")).intValue() != 2) {
            facts.put("old_rich", prior);
            facts.put("new_rich", incoming);
        }
        var plan = (Map<String, Object>) revisions.inventoryResolve(facts);
        var resolved = new LinkedHashMap<>("prior".equals(plan.get("base")) ? prior : incoming);
        resolved.putAll((Map<String, Object>) plan.get("changes"));
        if (resolved.get("magnet") == null || "".equals(resolved.get("magnet"))) resolved.remove("magnet");
        if (resolved.get("torrent") == null || "".equals(resolved.get("torrent"))) resolved.remove("torrent");
        if (resolved.get("published_version") == null) resolved.remove("published_version");
        return new Resolution(resolved, plan.get("slot"));
    }

    public Map<String, Object> write(Connection connection, Map<String, Object> incoming)
            throws SQLException, JsonProcessingException {
        var resolution = resolve(connection, incoming);
        var resolved = resolution.entry();
        var key = key(resolved);
        if (!(resolved.get("scope") instanceof String scope) || scope.isBlank())
            throw new IllegalArgumentException("Inventory entry requires a canonical scope");
        try (var statement = connection.prepareStatement(
                "INSERT INTO entries(hash,dataset,frequency,day,version,body,scope) VALUES(?,?,?,?,?,?,?) "
                + "ON CONFLICT(hash) DO UPDATE SET version=excluded.version, body=excluded.body, scope=excluded.scope")) {
            statement.setObject(1, resolved.get("info_hash"));
            for (int i = 0; i < key.size(); i++) statement.setObject(i + 2, key.get(i));
            statement.setObject(5, resolution.slot());
            statement.setString(6, mapper.writeValueAsString(resolved));
            statement.setString(7, scope);
            statement.executeUpdate();
        }
        return resolved;
    }
}
