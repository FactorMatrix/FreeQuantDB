package org.freequantdb.modules.storage.repository;

import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.market.service.MarketDefinitions;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/** Data-root dataset and subscription persistence. */
@Service
public class RegistryStorage implements DatasetRegistryApi {
    private final ObjectMapper mapper;
    private final MarketDefinitions definitions;

    public RegistryStorage(ObjectMapper mapper, MarketDefinitions definitions) {
        this.mapper = mapper;
        this.definitions = definitions;
    }

    @Override
    public boolean hasScope(String database, String scope) {
        return hasRegisteredScope(database, scope);
    }

    @Override
    public Object putPackageSelection(Connection connection, Object id, Object packages, ObjectMapper jsonMapper)
            throws SQLException, JsonProcessingException {
        return packageSelectionPut(connection, id, packages, jsonMapper);
    }

    /**
     * Check whether canonical {@code scope} is registered directly in the {@code datasets} table.
     */
    public static boolean hasRegisteredScope(String database, String scope) {
        if (scope == null || scope.isBlank()) return false;
        return Boolean.TRUE.equals(SqliteAccess.transaction(database, true, connection -> {
            try (var direct = connection.prepareStatement("SELECT 1 FROM datasets WHERE id=? LIMIT 1")) {
                direct.setString(1, scope);
                try (var rows = direct.executeQuery()) {
                    return rows.next();
                }
            }
        }));
    }

    public void installDefaults(String path) {
        SqliteAccess.transaction(path, false, connection -> {
            migrateLegacyDatasets(connection);
            migrateLegacySubscriptions(connection);
            for (var schema : definitions.defaults()) {
                register(connection, schema.get("id"), schema, true);
            }
            return null;
        });
    }

    public Map<String,String> patterns(String database, String id) {
        return SqliteAccess.transaction(database, true, connection -> {
            try (var query = connection.prepareStatement("SELECT rules FROM dataset_patterns WHERE id=?")) {
                query.setString(1, id);
                try (var rows = query.executeQuery()) {
                    if (!rows.next()) return null;
                var value = mapper.readTree(rows.getString(1));
                // Early SDK clients encoded an empty observation as [].
                if (value.isArray() && value.isEmpty()) return Map.of();
                return mapper.convertValue(value, new TypeReference<Map<String,String>>() {});
                }
            }
        });
    }

    public Map<String,Object> dataset(String database, String id) {
        return SqliteAccess.transaction(database, true, connection -> dataset(connection, id));
    }

    @SdkOperation("registry.initialize")
    public Object registryInitialize(Map<String, Object> args) {
        Object ok = SqliteAccess.initialize(args.get("path"));
        SqliteAccess.transaction(args.get("path"), false, connection -> {
            migrateLegacyDatasets(connection);
            migrateLegacySubscriptions(connection);
            return null;
        });
        return ok;
    }

    @SdkOperation("registry.dataset")
    public Object registryDataset(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> dataset(connection, args.get("id")));
    }

    public java.util.List<Map<String,Object>> datasets(String database) {
        return SqliteAccess.transaction(database, true, this::datasets);
    }

    @SdkOperation("registry.datasets")
    public Object registryDatasets(Map<String, Object> args) {
        return datasets((String)args.get("path"));
    }

    @SdkOperation("registry.register")
    public Object registryRegister(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false,
                connection -> register(connection, args, false));
    }

    @SdkOperation("registry.register_default")
    public Object registerDefault(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false,
                connection -> register(connection, args, true));
    }

    @SdkOperation("registry.subscription")
    public Object registrySubscription(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> subscription(connection, args.get("id")));
    }

    @SdkOperation("registry.subscriptions")
    public List<Map<String,Object>> registrySubscriptions(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> subscriptions(connection));
    }

    @SdkOperation("registry.subscription_put")
    public Object registrySubscriptionPut(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false,
                connection -> subscriptionPut(connection, args));
    }

    @SdkOperation("registry.subscription_update")
    public Object registrySubscriptionUpdate(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false,
                connection -> subscriptionUpdate(connection, args));
    }

    @SdkOperation("registry.subscription_delete")
    public Object registrySubscriptionDelete(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false,
                connection -> subscriptionDelete(connection, args));
    }

    @SdkOperation("registry.subscription_packages")
    public Map<String,String> subscriptionPackages(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), true,
                connection -> packageSelection(connection, args.get("id")));
    }

    @SdkOperation("registry.subscription_packages_put")
    public Object subscriptionPackagesPut(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false,
                connection -> packageSelectionPut(connection,args.get("id"),args.get("packages"),mapper));
    }

    public Object registrySubscriptionSchedule(Map<String, Object> args) {
        return SqliteAccess.transaction(args.get("path"), false,
                connection -> subscriptionSchedule(connection, (java.util.List<?>) args.get("rows")));
    }

    /**
     * Atomically migrate legacy parent dataset rows (with a {@code frequencies} array) in
     * {@code datasets} into independent canonical per-scope rows, preserving all historical
     * contract hashes, calendars, instruments, sessions, and custom {@code dataset_patterns}.
     */
    private void migrateLegacyDatasets(Connection connection) throws SQLException, JsonProcessingException {
        var all = new LinkedHashMap<String, Map<String, Object>>();
        try (var stmt = connection.createStatement();
             var rows = stmt.executeQuery("SELECT id, body FROM datasets ORDER BY id")) {
            while (rows.next()) {
                all.put(rows.getString(1), parse(rows.getString(2)));
            }
        }
        var legacy = new LinkedHashMap<String, Map<String, Object>>();
        for (var entry : all.entrySet()) {
            var body = entry.getValue();
            if (!entry.getKey().equals(body.get("scope"))
                    && body.get("frequencies") instanceof List<?> freqs && !freqs.isEmpty()
                    && body.get("market_contract") == null) {
                legacy.put(entry.getKey(), body);
            }
        }
        if (legacy.isEmpty()) return;

        int existingNonLegacy = all.size() - legacy.size();
        var toInsert = new LinkedHashMap<String, Map<String, Object>>();
        var patternMigrations = new LinkedHashMap<String, List<String>>();
        for (var entry : legacy.entrySet()) {
            String parentId = entry.getKey();
            var expanded = definitions.expandLegacyParent(parentId, entry.getValue());
            var targets = new ArrayList<String>(expanded.size());
            for (var child : expanded.entrySet()) {
                String scope = child.getKey();
                if (all.containsKey(scope) && !legacy.containsKey(scope)) {
                    throw new IllegalArgumentException("Legacy datasets migration conflict: canonical scope "
                            + scope + " already exists alongside legacy parent " + parentId);
                }
                if (toInsert.containsKey(scope)) {
                    throw new IllegalArgumentException("Legacy datasets migration conflict: duplicate target scope " + scope);
                }
                toInsert.put(scope, child.getValue());
                targets.add(scope);
            }
            patternMigrations.put(parentId, targets);
        }

        for (var entry : toInsert.entrySet()) {
            try (var insert = connection.prepareStatement("INSERT INTO datasets(id, body) VALUES(?, ?)")) {
                insert.setString(1, entry.getKey());
                insert.setString(2, mapper.writeValueAsString(entry.getValue()));
                insert.executeUpdate();
            }
        }
        for (var migration : patternMigrations.entrySet()) {
            String parentId = migration.getKey();
            String rules = null;
            try (var q = connection.prepareStatement("SELECT rules FROM dataset_patterns WHERE id=?")) {
                q.setString(1, parentId);
                try (var rs = q.executeQuery()) {
                    if (rs.next()) rules = rs.getString(1);
                }
            }
            if (rules != null) {
                for (String scope : migration.getValue()) {
                    try (var ins = connection.prepareStatement(
                            "INSERT OR IGNORE INTO dataset_patterns(id, rules) VALUES(?, ?)")) {
                        ins.setString(1, scope);
                        ins.setString(2, rules);
                        ins.executeUpdate();
                    }
                }
                try (var del = connection.prepareStatement("DELETE FROM dataset_patterns WHERE id=?")) {
                    del.setString(1, parentId);
                    del.executeUpdate();
                }
            }
            try (var del = connection.prepareStatement("DELETE FROM datasets WHERE id=?")) {
                del.setString(1, parentId);
                del.executeUpdate();
            }
        }

        int afterCount;
        try (var stmt = connection.createStatement();
             var rs = stmt.executeQuery("SELECT COUNT(*) FROM datasets")) {
            afterCount = rs.next() ? rs.getInt(1) : 0;
        }
        if (afterCount != existingNonLegacy + toInsert.size()) {
            throw new IllegalArgumentException("Legacy datasets migration count mismatch: expected="
                    + (existingNonLegacy + toInsert.size()) + ", actual=" + afterCount);
        }
    }


    /**
     * Upgrade persisted v0.2.7/v0.2.8 subscription JSON once, at the storage boundary.
     * Historical subscriptions store dataset/frequency but not scope, although their IDs
     * are already canonical full scopes. Preserve IDs, next_run, generation, running_job,
     * subscription_packages, result history and all other settings unchanged.
     */
    private void migrateLegacySubscriptions(Connection connection) throws SQLException, JsonProcessingException {
        var updates = new LinkedHashMap<String,String>();
        try (var query = connection.createStatement();
             var rows = query.executeQuery("SELECT id, body FROM subscriptions ORDER BY id")) {
            while (rows.next()) {
                String id = rows.getString("id");
                String original = rows.getString("body");
                if (original == null) continue;
                var body = parse(original);
                boolean changed = false;
                if (!"catalog".equals(id)) {
                    CatalogManifest.validateScope(id);
                    if (body.get("scope") instanceof String declared && !declared.isBlank() && !id.equals(declared))
                        throw new IllegalArgumentException("Legacy subscription migration conflict: ID " + id
                                + " differs from stored scope " + declared);
                    if (body.get("dataset") instanceof String dataset && !dataset.isBlank()) {
                        Object bar = body.get("frequency");
                        String legacy = bar instanceof String frequency && !frequency.isBlank()
                                ? dataset + "/" + frequency : dataset;
                        if (!id.equals(legacy))
                            throw new IllegalArgumentException("Legacy subscription migration conflict: ID " + id
                                    + " differs from legacy dataset " + legacy);
                    } else if (body.get("frequency") instanceof String frequency && !frequency.isBlank()) {
                        throw new IllegalArgumentException("Legacy subscription migration lacks dataset: " + id);
                    }
                    if (!id.equals(body.get("scope"))) {
                        body.put("scope", id);
                        changed = true;
                    }
                }
                if (body.containsKey("dataset")) { body.remove("dataset"); changed = true; }
                if (body.containsKey("frequency")) { body.remove("frequency"); changed = true; }
                if (changed) updates.put(id, mapper.writeValueAsString(body));
            }
        }
        if (updates.isEmpty()) return;
        try (var update = connection.prepareStatement("UPDATE subscriptions SET body=? WHERE id=?")) {
            for (var entry : updates.entrySet()) {
                update.setString(1, entry.getValue());
                update.setString(2, entry.getKey());
                if (update.executeUpdate() != 1)
                    throw new IllegalArgumentException("Legacy subscription migration lost row " + entry.getKey());
            }
        }
    }

    private Map<String, Object> schemaView(Map<String, Object> body) {
        return body;
    }

    private Map<String, Object> parse(String json) throws JsonProcessingException {
        return mapper.readValue(json, new TypeReference<>() {});
    }

    private Map<String,Object> dataset(Connection connection, Object id) throws SQLException, JsonProcessingException {
        try (var statement = connection.prepareStatement("SELECT body FROM datasets WHERE id=?")) {
            statement.setObject(1, id);
            try (var rows = statement.executeQuery()) { return rows.next() ? schemaView(parse(rows.getString(1))) : null; }
        }
    }

    private java.util.List<Map<String,Object>> datasets(Connection connection) throws SQLException, JsonProcessingException {
        var result = new ArrayList<Map<String, Object>>();
        try (var statement = connection.prepareStatement("SELECT body FROM datasets ORDER BY id");
                var rows = statement.executeQuery()) {
            while (rows.next()) result.add(schemaView(parse(rows.getString(1))));
        }
        return result;
    }

    @SuppressWarnings("unchecked")
    private Object register(Connection connection, Map<String, Object> args, boolean defaults)
            throws SQLException, JsonProcessingException {
        if (!(args.get("body") instanceof Map<?, ?> raw)) throw new IllegalArgumentException("Invalid dataset schema");
        var body = (Map<String, Object>) raw;
        Object id = args.get("id");
        if (!defaults) {
            try (var delete = connection.prepareStatement("DELETE FROM dataset_patterns WHERE id=?")) {
                delete.setObject(1, id);
                delete.executeUpdate();
            }
            // Local SDK extensions are separate from the schema used for historical package hashes.
            if (args.get("patterns") instanceof Map<?,?> patterns && !patterns.isEmpty()) {
                for (var rule : patterns.values()) java.util.regex.Pattern.compile((String) rule);
                try (var insert = connection.prepareStatement("INSERT INTO dataset_patterns VALUES(?,?)")) {
                    insert.setObject(1, id);
                    insert.setString(2, mapper.writeValueAsString(patterns));
                    insert.executeUpdate();
                }
            }
        }
        return register(connection, id, body, defaults);
    }

    private Object register(Connection connection, Object id, Map<String,Object> body, boolean defaults)
            throws SQLException, JsonProcessingException {
        String encoded = mapper.writeValueAsString(body);
        if (!defaults) {
            try (var statement = connection.prepareStatement(
                    "INSERT INTO datasets VALUES(?,?) ON CONFLICT(id) DO UPDATE SET body=excluded.body")) {
                statement.setObject(1, id); statement.setString(2, encoded); statement.executeUpdate();
            }
            return true;
        }
        String previous = null;
        try (var statement = connection.prepareStatement("SELECT body FROM datasets WHERE id=?")) {
            statement.setObject(1, id);
            try (var rows = statement.executeQuery()) { if (rows.next()) previous = rows.getString(1); }
        }
        if (previous == null) {
            try (var statement = connection.prepareStatement("INSERT OR IGNORE INTO datasets VALUES(?,?)")) {
                statement.setObject(1, id); statement.setString(2, encoded); statement.executeUpdate();
            }
        } else {
            var saved = parse(previous);
            var changes = new TreeSet<String>(saved.keySet());
            changes.addAll(body.keySet());
            changes.removeIf(key -> java.util.Objects.equals(saved.get(key), body.get(key)));
            if (!changes.isEmpty() && definitions.schemaRefreshScope(changes)) {
                try (var statement = connection.prepareStatement("UPDATE datasets SET body=? WHERE id=? AND body=?")) {
                    statement.setString(1, encoded); statement.setObject(2, id); statement.setString(3, previous);
                    statement.executeUpdate();
                }
            }
        }
        return true;
    }

    private Map<String, Object> row(java.sql.ResultSet rows) throws SQLException, JsonProcessingException {
        var result = new LinkedHashMap<String, Object>();
        result.put("id", rows.getObject("id"));
        result.put("body", mapper.readValue(rows.getString("body"), Object.class));
        result.put("next_run", rows.getObject("next_run"));
        return result;
    }

    private Object subscription(Connection connection, Object id) throws SQLException, JsonProcessingException {
        try (var statement = connection.prepareStatement("SELECT * FROM subscriptions WHERE id=?")) {
            statement.setObject(1, id);
            try (var rows = statement.executeQuery()) { return rows.next() ? row(rows) : null; }
        }
    }

    private List<Map<String,Object>> subscriptions(Connection connection) throws SQLException, JsonProcessingException {
        var result = new ArrayList<Map<String, Object>>();
        try (var statement = connection.prepareStatement("SELECT * FROM subscriptions"); var rows = statement.executeQuery()) {
            while (rows.next()) result.add(row(rows));
        }
        return result;
    }

    private Object subscriptionPut(Connection connection, Map<String, Object> args) throws SQLException, JsonProcessingException {
        try (var statement = connection.prepareStatement("INSERT INTO subscriptions VALUES(?,?,?) ON CONFLICT(id) "
                + "DO UPDATE SET body=excluded.body,next_run=excluded.next_run")) {
            statement.setObject(1, args.get("id"));
            statement.setString(2, mapper.writeValueAsString(args.get("body")));
            statement.setObject(3, args.get("next_run"));
            statement.executeUpdate();
        }
        if (Boolean.TRUE.equals(args.get("reset_selection"))) deleteSelection(connection, args.get("id"));
        return true;
    }

    private Object subscriptionUpdate(Connection connection, Map<String, Object> args) throws SQLException, JsonProcessingException {
        try (var statement = connection.prepareStatement("UPDATE subscriptions SET body=?,next_run=? WHERE id=?")) {
            statement.setString(1, mapper.writeValueAsString(args.get("body")));
            statement.setObject(2, args.get("due")); statement.setObject(3, args.get("id")); statement.executeUpdate();
        }
        return true;
    }

    private Object subscriptionSchedule(Connection connection, java.util.List<?> rows) throws SQLException, JsonProcessingException {
        try (var statement = connection.prepareStatement("UPDATE subscriptions SET body=?,next_run=? WHERE id=?")) {
            for (Object row : rows) {
                var item = (Map<?, ?>) row;
                statement.setString(1, mapper.writeValueAsString(item.get("body")));
                statement.setObject(2, item.get("next_run"));
                statement.setObject(3, item.get("id"));
                statement.addBatch();
            }
            statement.executeBatch();
        }
        return true;
    }

    private static void deleteSelection(Connection connection, Object id) throws SQLException {
        try (var statement = connection.prepareStatement("DELETE FROM subscription_packages WHERE id=?")) {
            statement.setObject(1, id); statement.executeUpdate();
        }
    }

    private Object subscriptionDelete(Connection connection, Map<String, Object> args) throws SQLException {
        try (var statement = connection.prepareStatement("DELETE FROM subscriptions WHERE id=?")) {
            statement.setObject(1, args.get("id")); statement.executeUpdate();
        }
        deleteSelection(connection, args.get("id"));
        return true;
    }

    private Map<String,String> packageSelection(Connection connection, Object id) throws SQLException, JsonProcessingException {
        try (var statement = connection.prepareStatement("SELECT body FROM subscription_packages WHERE id=?")) {
            statement.setObject(1, id);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) return null;
                var value = mapper.readTree(rows.getString(1));
                // Early SDK clients encoded an empty observation as [].
                if (value.isArray() && value.isEmpty()) return Map.of();
                return mapper.convertValue(value, new TypeReference<Map<String,String>>() {});
            }
        }
    }

    public static Object packageSelectionPut(Connection connection,Object id,Object packages,ObjectMapper mapper) throws SQLException, JsonProcessingException {
        if (packages == null) return true;
        try (var statement = connection.prepareStatement("INSERT INTO subscription_packages VALUES(?,?) "
                + "ON CONFLICT(id) DO UPDATE SET body=excluded.body")) {
            statement.setObject(1, id);
            statement.setString(2, mapper.writeValueAsString(packages));
            statement.executeUpdate();
        }
        return true;
    }
}
