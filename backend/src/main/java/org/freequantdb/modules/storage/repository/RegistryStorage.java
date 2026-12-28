package org.freequantdb.modules.storage.repository;

import org.freequantdb.infrastructure.sqlite.SqliteAccess;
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
     * Check whether {@code scope} is registered in SQLite either directly by full scope ID or
     * via a parent market contract declaring the trailing segment.
     */
    public static boolean hasRegisteredScope(String database, String scope) {
        if (scope == null || scope.isBlank()) return false;
        return Boolean.TRUE.equals(SqliteAccess.transaction(database, true, connection -> {
            try (var direct = connection.prepareStatement("SELECT 1 FROM datasets WHERE id=? LIMIT 1")) {
                direct.setString(1, scope);
                try (var rows = direct.executeQuery()) {
                    if (rows.next()) return true;
                }
            }
            int slash = scope.lastIndexOf('/');
            if (slash <= 0 || slash >= scope.length() - 1) return false;
            String parent = scope.substring(0, slash);
            String leaf = scope.substring(slash + 1);
            try (var nested = connection.prepareStatement(
                    "SELECT 1 FROM datasets d, json_each(d.body,'$.frequencies') f WHERE d.id=? AND f.value=? LIMIT 1")) {
                nested.setString(1, parent);
                nested.setString(2, leaf);
                try (var rows = nested.executeQuery()) {
                    return rows.next();
                }
            }
        }));
    }

    public void installDefaults(String path) {
        SqliteAccess.transaction(path, false, connection -> {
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
        return SqliteAccess.initialize(args.get("path"));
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

    @SuppressWarnings("unchecked")
    private Map<String, Object> schemaView(Map<String, Object> body) {
        var fields = body.get("frequency_fields") instanceof Map<?, ?> values ? (Map<String, Object>) values : Map.<String, Object>of();
        var request = new LinkedHashMap<String, Object>();
        request.put("action", "read");
        request.put("frequency", null);
        request.put("hasMinute", body.get("frequencies") instanceof java.util.List<?> f && f.contains("1m"));
        request.put("fields", body.get("fields"));
        request.put("keys", body.get("primary_key"));
        request.put("perMinute", fields.get("1m"));
        var update = (Map<String, Object>) definitions.schemaMinuteView(request);
        if (update.isEmpty()) return body;
        var result = new LinkedHashMap<>(body);
        if (update.containsKey("perMinute")) {
            var frequencies = new LinkedHashMap<>(fields);
            frequencies.put("1m", update.get("perMinute"));
            result.put("frequency_fields", frequencies);
        }
        if (update.containsKey("fields")) {
            result.put("fields", update.get("fields"));
            result.put("primary_key", update.get("primary_key"));
        }
        return result;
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
            if (!changes.isEmpty() && saved.get("frequencies") instanceof java.util.List<?> previousFrequencies
                    && body.get("frequencies") instanceof java.util.List<?> frequencies
                    && definitions.schemaRefresh(changes, previousFrequencies, frequencies)) {
                try (var statement = connection.prepareStatement("UPDATE datasets SET body=? WHERE id=? AND body=?")) {
                    statement.setString(1, encoded); statement.setObject(2, id); statement.setString(3, previous);
                    statement.executeUpdate();
                }
            }
        }
        return true;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> row(java.sql.ResultSet rows) throws SQLException, JsonProcessingException {
        var result = new LinkedHashMap<String, Object>();
        Object id = rows.getObject("id");
        Object parsedBody = mapper.readValue(rows.getString("body"), Object.class);
        if (parsedBody instanceof Map<?, ?> raw && id instanceof String scope && !"catalog".equals(scope)
                && raw.get("scope") == null) {
            var migrated = new LinkedHashMap<String, Object>((Map<String, Object>) raw);
            migrated.put("scope", scope);
            parsedBody = migrated;
        }
        result.put("id", id);
        result.put("body", parsedBody);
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
