package org.freequantdb.modules.storage.repository;

import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.InventoryRevisions;
import org.freequantdb.modules.validation.api.ValidationInventoryLookup;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Read and select package identities within one consistent SQLite snapshot. */
@Service
public class InventoryQueryStorage implements ValidationInventoryLookup {
    private final ObjectMapper mapper;
    private final InventoryRevisions revisions;

    public InventoryQueryStorage(ObjectMapper mapper, InventoryRevisions revisions) {
        this.mapper = mapper;
        this.revisions = revisions;
    }

    @Override
    @SuppressWarnings("unchecked")
    public Map<String, Object> entriesByHash(Path database, List<String> ids) {
        if (ids == null || ids.isEmpty()) return Map.of();
        return (Map<String, Object>) inventoryByHash(Map.of("path", database.toString(), "ids", ids));
    }

    @Override
    public Object activeHashForKey(Path database, Object key) {
        return inventoryActiveHash(Map.of("path", database.toString(), "key", key));
    }

    public record LocalPackage(String identity, long size, long modified, String first, String last) { }
    public record LocalTask(String status, String reason) { }
    public record ActiveRecord(String hash, String day, long size, long modified, String file, String verification, String sha256) { }
    public record CalendarSnapshot(Map<String, LocalPackage> files, Map<String, LocalTask> tasks) {
        public static CalendarSnapshot empty() { return new CalendarSnapshot(Map.of(), Map.of()); }
    }

    /** Fast lookup of active verification evidence for one (scope, day) partition. */
    public ActiveRecord activeForScopeDay(Path database, String scope, String day) {
        return SqliteAccess.transaction(database.toString(), true, connection -> {
            try (var statement = connection.prepareStatement("""
                    SELECT a.hash, a.day, a.size, a.mtime_ns, json_extract(e.body, '$.file'),
                           CASE WHEN b.hash IS NULL THEN 'full' ELSE 'bt' END,
                           COALESCE(v.sha256, json_extract(e.body, '$.sha256'))
                    FROM active a
                    JOIN entries e ON e.hash = a.hash
                    LEFT JOIN bt_verified_versions b ON b.hash = a.hash
                    LEFT JOIN verified_versions v ON v.hash = a.hash
                    WHERE a.scope = ? AND a.day = ?
                    LIMIT 1
                    """)) {
                statement.setString(1, scope);
                statement.setString(2, day);
                try (var rows = statement.executeQuery()) {
                    if (!rows.next()) return null;
                    if (rows.getObject(3) == null || rows.getObject(4) == null) return null;
                    return new ActiveRecord(
                            rows.getString(1),
                            rows.getString(2),
                            rows.getLong(3),
                            rows.getLong(4),
                            rows.getString(5),
                            rows.getString(6),
                            rows.getString(7));
                }
            }
        });
    }

    /** Batch lookup of all active verification records for one scope, keyed by canonical file path. */
    public Map<String, ActiveRecord> activeByScope(Path database, String scope) {
        return SqliteAccess.transaction(database.toString(), true, connection -> {
            var result = new LinkedHashMap<String, ActiveRecord>();
            try (var statement = connection.prepareStatement("""
                    SELECT a.hash, a.day, a.size, a.mtime_ns, json_extract(e.body, '$.file'),
                           CASE WHEN b.hash IS NULL THEN 'full' ELSE 'bt' END,
                           COALESCE(v.sha256, json_extract(e.body, '$.sha256'))
                    FROM active a
                    JOIN entries e ON e.hash = a.hash
                    LEFT JOIN bt_verified_versions b ON b.hash = a.hash
                    LEFT JOIN verified_versions v ON v.hash = a.hash
                    WHERE a.scope = ?
                    """)) {
                statement.setString(1, scope);
                try (var rows = statement.executeQuery()) {
                    while (rows.next()) {
                        String file = rows.getString(5);
                        if (file != null && rows.getObject(3) != null && rows.getObject(4) != null) {
                            result.put(file, new ActiveRecord(
                                    rows.getString(1),
                                    rows.getString(2),
                                    rows.getLong(3),
                                    rows.getLong(4),
                                    file,
                                    rows.getString(6),
                                    rows.getString(7)));
                        }
                    }
                }
            }
            return result;
        });
    }

    public CalendarSnapshot calendarByScope(Path database, String scope, List<String> identities) {
        return (CalendarSnapshot) SqliteAccess.transaction(database.toString(), true, connection -> {
            var files = new LinkedHashMap<String, LocalPackage>();
            try (var statement = connection.prepareStatement("""
                    SELECT json_extract(e.body,'$.file'),a.hash,a.size,a.mtime_ns,
                      coalesce(nullif(json_extract(e.body,'$.start_date'),''),json_extract(e.body,'$.trading_date')),
                      coalesce(nullif(json_extract(e.body,'$.end_date'),''),json_extract(e.body,'$.trading_date'))
                    FROM active a JOIN entries e ON e.hash=a.hash
                    WHERE a.scope=?
                    """)) {
                statement.setString(1, scope);
                try (var rows = statement.executeQuery()) {
                    while (rows.next()) {
                        String file = rows.getString(1);
                        if (file != null && rows.getObject(3) != null && rows.getObject(4) != null)
                            files.put(file, new LocalPackage(rows.getString(2), rows.getLong(3), rows.getLong(4),
                                    rows.getString(5), rows.getString(6)));
                    }
                }
            }
            var tasks = new LinkedHashMap<String, LocalTask>();
            if (!identities.isEmpty()) {
                try (var statement = connection.prepareStatement("""
                        SELECT t.id,t.status,t.reason FROM json_each(?) AS selected
                        CROSS JOIN tasks AS t ON t.id=selected.value
                        """)) {
                    statement.setString(1, mapper.writeValueAsString(identities));
                    try (var rows = statement.executeQuery()) {
                        while (rows.next()) tasks.put(rows.getString(1), new LocalTask(rows.getString(2), rows.getString(3)));
                    }
                }
            }
            return new CalendarSnapshot(Map.copyOf(files), Map.copyOf(tasks));
        });
    }

    public CalendarSnapshot calendar(Path database, String dataset, String frequency, List<String> identities) {
        String scope = (frequency == null || frequency.isEmpty()) ? dataset : dataset + "/" + frequency;
        return calendarByScope(database, scope, identities);
    }

    /** Return the UI's first page of known symbols for a canonical {@code scope}. */
    @SuppressWarnings("unchecked")
    public List<String> suggestedSymbols(Path db, String scope, Set<String> ids) {
        if (ids.isEmpty()) return List.of();
        return (List<String>) SqliteAccess.transaction(db.toString(),true,connection -> {
            try (var sql = connection.prepareStatement("""
                    SELECT DISTINCT symbol.value FROM json_each(?) AS requested
                    CROSS JOIN entries AS e ON e.hash=requested.value
                    CROSS JOIN json_each(e.body,'$.symbols') AS symbol
                    WHERE e.scope=? AND symbol.type='text'
                      AND NOT EXISTS (
                        SELECT 1 FROM entries AS newer
                        WHERE newer.scope=e.scope AND newer.day=e.day
                          AND (abs(newer.version)>abs(e.version) OR newer.version=-e.version AND newer.version<0))
                    ORDER BY symbol.value LIMIT 100
                    """)) {
                sql.setString(1,mapper.writeValueAsString(ids)); sql.setString(2,scope);
                var symbols = new ArrayList<String>();
                try (var rows=sql.executeQuery()) { while (rows.next()) symbols.add(rows.getString(1)); }
                return symbols;
            }
        });
    }

    /** Query and planning use the same active, published and child revisions even during replacement. */
    public record MarketInventory(List<Map<String, Object>> published, List<Map<String, Object>> active,
                                  List<Map<String, Object>> children) {}

    @SuppressWarnings("unchecked")
    public MarketInventory marketInventoryByScope(Path database, String scope, String first, String last) {
        return marketInventoryByScope(database, scope, first, last, false, true);
    }

    @SuppressWarnings("unchecked")
    public MarketInventory marketInventoryByScope(Path database, String scope, String first, String last,
                                                  boolean publishedArchives, boolean includePublished) {
        if (scope == null || scope.isBlank())
            throw new IllegalArgumentException("Market inventory requires a canonical scope");
        var args = new LinkedHashMap<String, Object>();
        args.put("scope", scope);
        args.put("first", first);
        args.put("last", last);
        args.put("latest", true);
        return queryMarketInventory(database, args, publishedArchives, includePublished);
    }

    @SuppressWarnings("unchecked")
    public MarketInventory marketInventory(Path database, String dataset, String frequency, String first, String last) {
        return marketInventory(database,dataset,frequency,first,last,false);
    }

    @SuppressWarnings("unchecked")
    public MarketInventory marketInventory(Path database,String dataset,String frequency,String first,String last,boolean publishedArchives) {
        return marketInventory(database,dataset,frequency,first,last,publishedArchives,true);
    }

    public MarketInventory instrumentInventoryByScope(Path database, String scope) {
        var args = new LinkedHashMap<String, Object>();
        args.put("scope", scope);
        args.put("latest", true);
        return (MarketInventory) SqliteAccess.transaction(database.toString(), true, connection -> {
            var active = (List<Map<String, Object>>) active(connection, args);
            var ranges = new java.util.TreeMap<String, String>();
            var archives = new ArrayList<Map<String, Object>>();
            for (var item : active) {
                var body = mapper.readValue((String) item.get("body"), new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {});
                item.put("body", body);
                archives.add(body);
            }
            for (var body : archives) {
                boolean sparse = body.get("schema_version") instanceof Number version && version.intValue() == 2;
                if (InventoryRevisions.needsChildDigests((String) body.get("period_kind"), sparse)) {
                    var bounds = org.freequantdb.modules.catalog.model.CatalogManifest.bounds((String) body.get("period"));
                    ranges.merge(bounds.start().toString(), bounds.end().toString(), (a, b) -> a.compareTo(b) > 0 ? a : b);
                }
            }
            var spans = new ArrayList<List<String>>();
            for (var range : ranges.entrySet()) {
                if (!spans.isEmpty()) {
                    var previous = spans.get(spans.size() - 1);
                    if (range.getKey().compareTo(previous.get(1)) <= 0) {
                        if (range.getValue().compareTo(previous.get(1)) > 0) previous.set(1, range.getValue());
                        continue;
                    }
                }
                spans.add(new ArrayList<>(List.of(range.getKey(), range.getValue())));
            }
            args.put("spans", spans);
            var children = spans.isEmpty() ? List.<Map<String, Object>>of()
                    : (List<Map<String, Object>>) dayFacts(connection, args);
            return new MarketInventory(List.of(), active, children);
        });
    }

    public MarketInventory instrumentInventory(Path database,String dataset,String frequency) {
        return marketInventory(database,dataset,frequency,null,null,false,false);
    }

    @SuppressWarnings("unchecked")
    private MarketInventory marketInventory(Path database,String dataset,String frequency,String first,String last,
                                            boolean publishedArchives,boolean includePublished) {
        if ((dataset == null || dataset.isEmpty()) && (frequency == null || frequency.isEmpty()))
            throw new IllegalArgumentException("Market inventory requires dataset/frequency");
        String scope = (frequency == null || frequency.isEmpty())
                ? dataset
                : (dataset == null || dataset.isEmpty() ? frequency : dataset + "/" + frequency);
        return marketInventoryByScope(database, scope, first, last, publishedArchives, includePublished);
    }

    @SuppressWarnings("unchecked")
    private MarketInventory queryMarketInventory(Path database, Map<String, Object> args,
                                                 boolean publishedArchives, boolean includePublished) {
        return (MarketInventory) SqliteAccess.transaction(database.toString(), true, connection -> {
            var published = includePublished ? (List<Map<String, Object>>) entries(connection, args) : List.<Map<String,Object>>of();
            var active = (List<Map<String, Object>>) active(connection, args);
            var ranges = new java.util.TreeMap<String, String>();
            var archives = new ArrayList<Map<String,Object>>();
            if (publishedArchives) archives.addAll(published);
            for (var item : active) {
                var body = mapper.readValue((String) item.get("body"), new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {});
                item.put("body", body);
                archives.add(body);
            }
            for (var body : archives) {
                boolean sparse = body.get("schema_version") instanceof Number version && version.intValue() == 2;
                if (InventoryRevisions.needsChildDigests((String) body.get("period_kind"), sparse)) {
                    var bounds = org.freequantdb.modules.catalog.model.CatalogManifest.bounds((String) body.get("period"));
                    ranges.merge(bounds.start().toString(), bounds.end().toString(), (a, b) -> a.compareTo(b) > 0 ? a : b);
                }
            }
            var spans = new ArrayList<List<String>>();
            for (var range : ranges.entrySet()) {
                if (!spans.isEmpty()) {
                    var previous = spans.get(spans.size() - 1);
                    if (range.getKey().compareTo(previous.get(1)) <= 0) {
                        if (range.getValue().compareTo(previous.get(1)) > 0) previous.set(1, range.getValue());
                        continue;
                    }
                }
                spans.add(new ArrayList<>(List.of(range.getKey(), range.getValue())));
            }
            args.put("spans", spans);
            var children = spans.isEmpty() ? List.<Map<String, Object>>of()
                    : (List<Map<String, Object>>) dayFacts(connection, args);
            return new MarketInventory(published, active, children);
        });
    }

    @SdkOperation("inventory.entries")
    public Object inventoryEntries(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> entries(connection, args));
    }

    @SdkOperation("inventory.by_hash")
    public Object inventoryByHash(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> byHash(connection, args.get("ids")));
    }

    @SdkOperation("inventory.day_facts")
    public Object inventoryDayFacts(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> dayFacts(connection, args));
    }

    @SdkOperation("inventory.verified")
    public Object inventoryVerified(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> verified(connection, args.get("id")));
    }

    @SdkOperation("inventory.active")
    public Object inventoryActive(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> active(connection, args));
    }

    public Object inventoryActiveFiles(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> activeFiles(connection, args));
    }

    @SdkOperation("inventory.active_hash")
    public Object inventoryActiveHash(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> activeHash(connection, args));
    }

    @SuppressWarnings("unchecked")
    private Object entries(Connection connection, Map<String, Object> args) throws SQLException, JsonProcessingException {
        var sql = new StringBuilder("SELECT hash,dataset,frequency,scope,day,version AS slot,"
                + "COALESCE(json_extract(body,'$.start_date'),'') AS start,"
                + "COALESCE(json_extract(body,'$.end_date'),'') AS end FROM entries WHERE 1=1");
        var values = new ArrayList<Object>();
        if (args.get("scope") instanceof String scope && !scope.isEmpty()) {
            sql.append(" AND scope=?");
            values.add(scope);
        } else {
            for (String column : List.of("dataset", "frequency")) {
                if (args.get(column) != null && !args.get(column).equals("")) {
                    sql.append(" AND ").append(column).append("=?");
                    values.add(args.get(column));
                }
            }
        }
        if (args.get("day") != null && !args.get("day").equals("")) {
            sql.append(" AND day=?");
            values.add(args.get("day"));
        }
        // Calendar coverage can span a year. Filter by the actual package interval, never its slot.
        if (args.get("first") instanceof String first) {
            sql.append(" AND COALESCE(json_extract(body,'$.end_date'),'') >= ?");
            values.add(first);
        }
        if (args.get("last") instanceof String last) {
            sql.append(" AND COALESCE(json_extract(body,'$.start_date'),'') <= ?");
            values.add(last);
        }
        var rows = new ArrayList<Map<String, Object>>();
        try (var statement = connection.prepareStatement(sql.toString())) {
            for (int i = 0; i < values.size(); i++) statement.setObject(i + 1, values.get(i));
            try (var result = statement.executeQuery()) {
                while (result.next()) {
                    var row = new LinkedHashMap<String, Object>();
                    for (String key : List.of("hash", "dataset", "frequency", "scope", "day", "slot", "start", "end"))
                        row.put(key, result.getObject(key));
                    rows.add(row);
                }
            }
        }
        if (rows.isEmpty()) return List.of();
        var params = new LinkedHashMap<String, Object>();
        params.put("entries", rows); params.put("first", args.get("first"));
        params.put("last", args.get("last")); params.put("latest", args.get("latest"));
        var positions = (List<Integer>) revisions.inventorySelect(params);
        var ids = positions.stream().map(position -> rows.get(position).get("hash")).toList();
        var bodies = (Map<String, Object>) byHash(connection, ids);
        return ids.stream().map(bodies::get).toList();
    }

    public Object byHash(Connection connection, Object ids) throws SQLException, JsonProcessingException {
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
        boolean byScope = args.get("scope") instanceof String s && !s.isEmpty();
        var result = new ArrayList<Map<String, Object>>();
        String filter = byScope ? "e.scope=?" : "e.dataset=? AND e.frequency=?";
        try (var statement = connection.prepareStatement("SELECT e.day,e.version AS slot,"
                + "json_extract(e.body,'$.schema_version') AS schema_version,"
                + "json_extract(e.body,'$.daily_sources.\"' || e.day || '\"') AS digest "
                + "FROM json_each(?) AS span CROSS JOIN entries AS e WHERE " + filter + " "
                + "AND e.day BETWEEN json_extract(span.value,'$[0]') AND json_extract(span.value,'$[1]')")) {
            statement.setString(1, mapper.writeValueAsString(args.get("spans")));
            if (byScope) {
                statement.setObject(2, args.get("scope"));
            } else {
                statement.setObject(2, args.get("dataset"));
                statement.setObject(3, args.get("frequency"));
            }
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

    public Object verified(Connection connection, Object id) throws SQLException {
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

    public Object active(Connection connection, Map<String, Object> args) throws SQLException, JsonProcessingException {
        var sql = new StringBuilder("SELECT e.body,a.verified_at,a.mtime_ns,a.size,"
                + "CASE WHEN b.hash IS NULL THEN 'full' ELSE 'bt' END AS verification "
                + "FROM active a JOIN entries e ON e.hash=a.hash "
                + "LEFT JOIN bt_verified_versions b ON b.hash=a.hash WHERE 1=1");
        var parameters = new ArrayList<Object>();
        if (args.get("scope") instanceof String scope && !scope.isEmpty()) {
            sql.append(" AND a.scope=?");
            parameters.add(scope);
        } else {
            String reqDataset = args.get("dataset") instanceof String d && !d.isEmpty() ? d : null;
            String reqFreq = args.get("frequency") instanceof String f && !f.isEmpty() ? f : null;
            if (reqDataset != null && reqFreq != null) {
                sql.append(" AND a.dataset=? AND a.frequency=?");
                parameters.add(reqDataset);
                parameters.add(reqFreq);
            } else if (reqDataset != null) {
                sql.append(" AND (a.scope=? OR a.scope LIKE ?)");
                parameters.add(reqDataset);
                parameters.add(reqDataset + "/%");
            } else if (reqFreq != null) {
                sql.append(" AND (a.frequency=? OR a.scope LIKE ?)");
                parameters.add(reqFreq);
                parameters.add("%/" + reqFreq);
            }
        }
        if (args.get("day") instanceof String day && !day.isEmpty()) {
            sql.append(" AND a.day=?");
            parameters.add(day);
        }
        if (args.get("first") instanceof String first && !first.isEmpty()) {
            sql.append(" AND COALESCE(json_extract(e.body,'$.end_date'),'') >= ?");
            parameters.add(first);
        }
        if (args.get("last") instanceof String last && !last.isEmpty()) {
            sql.append(" AND COALESCE(json_extract(e.body,'$.start_date'),'') <= ?");
            parameters.add(last);
        }
        sql.append(" ORDER BY a.day");
        var result = new ArrayList<Map<String, Object>>();
        try (var statement = connection.prepareStatement(sql.toString())) {
            for (int i = 0; i < parameters.size(); i++) statement.setObject(i + 1, parameters.get(i));
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    String body = rows.getString("body");
                    var row = new LinkedHashMap<String, Object>();
                    row.put("body", body);
                    for (String key : List.of("verified_at", "mtime_ns", "size", "verification"))
                        row.put(key, rows.getObject(key));
                    result.add(row);
                }
            }
        }
        return result;
    }

    public record ActiveFile(String path, long size, long modified) {}

    public Map<String,ActiveFile> activeEvidenceByScope(java.nio.file.Path database, String scope) {
        var files = new LinkedHashMap<String,ActiveFile>();
        var rows = inventoryActiveFiles(Map.of("path", database.toString(), "scope", scope));
        if (rows instanceof Map<?,?> entries) entries.forEach((path, value) -> {
            if (value instanceof List<?> row && row.get(0) instanceof String hash
                    && row.get(1) instanceof Number size && row.get(2) instanceof Number modified)
                files.put(hash, new ActiveFile((String) path, size.longValue(), modified.longValue()));
        });
        return files;
    }

    public Map<String,ActiveFile> activeEvidence(java.nio.file.Path database, String dataset, String frequency) {
        var files = new LinkedHashMap<String,ActiveFile>();
        var rows = inventoryActiveFiles(Map.of("path",database.toString(),"scope",List.of(dataset,frequency)));
        if (rows instanceof Map<?,?> entries) entries.forEach((path, value) -> {
            if (value instanceof List<?> row && row.get(0) instanceof String hash
                    && row.get(1) instanceof Number size && row.get(2) instanceof Number modified)
                files.put(hash, new ActiveFile((String)path, size.longValue(), modified.longValue()));
        });
        return files;
    }

    private Object activeFiles(Connection connection, Map<String, Object> args) throws SQLException {
        var result = new LinkedHashMap<String, Object>();
        String sql = "SELECT json_extract(e.body, '$.file') AS file,a.hash,a.size,a.mtime_ns "
                + "FROM active a JOIN entries e ON e.hash=a.hash";
        boolean hasScope = args.get("scope") instanceof List<?>;
        boolean hasScopeString = args.get("scope") instanceof String;
        if (hasScope) sql += " WHERE a.dataset=? AND a.frequency=?";
        else if (hasScopeString) sql += " WHERE a.scope=?";
        try (var statement = connection.prepareStatement(sql)) {
            if (hasScope) {
                var scope = (List<?>) args.get("scope");
                if (scope.size() != 2) throw new IllegalArgumentException("Invalid dataset scope");
                statement.setObject(1, scope.get(0)); statement.setObject(2, scope.get(1));
            } else if (hasScopeString) {
                statement.setObject(1, args.get("scope"));
            }
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    var evidence = new ArrayList<Object>();
                    evidence.add(rows.getObject("hash")); evidence.add(rows.getObject("size"));
                    evidence.add(rows.getObject("mtime_ns"));
                    result.put(rows.getString("file"), evidence);
                }
            }
        }
        return result;
    }

    private Object activeHash(Connection connection, Map<String, Object> args) throws SQLException {
        if (args.get("scope") instanceof String scope && !scope.isBlank()
                && args.get("day") instanceof String day && !day.isBlank()) {
            try (var statement = connection.prepareStatement("SELECT hash FROM active WHERE scope=? AND day=? LIMIT 1")) {
                statement.setString(1, scope);
                statement.setString(2, day);
                try (var rows = statement.executeQuery()) { return rows.next() ? rows.getString(1) : null; }
            }
        }
        if (!(args.get("key") instanceof List<?> key) || key.size() != 3)
            throw new IllegalArgumentException("Invalid package partition");
        try (var statement = connection.prepareStatement("SELECT hash FROM active WHERE dataset=? AND frequency=? AND day=?")) {
            for (int i = 0; i < 3; i++) statement.setObject(i + 1, key.get(i));
            try (var rows = statement.executeQuery()) { return rows.next() ? rows.getString(1) : null; }
        }
    }
}
