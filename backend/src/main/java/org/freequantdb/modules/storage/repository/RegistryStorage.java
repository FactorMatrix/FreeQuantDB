package org.freequantdb.modules.storage.repository;

import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.query.service.MarketDefinitions;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/** Data-root dataset and subscription persistence. */
@Service
public class RegistryStorage implements ManagementDomain {
    private static final Set<String> READS = Set.of("registry.dataset", "registry.datasets", "registry.subscription",
            "registry.subscriptions", "registry.subscription_packages");
    private final ObjectMapper mapper;
    private final MarketDefinitions definitions;

    public RegistryStorage(ObjectMapper mapper, MarketDefinitions definitions) {
        this.mapper = mapper;
        this.definitions = definitions;
    }

    /** Custom markets can be registered by the SDK independently of the built-in definitions. */
    public static boolean declaresFrequency(String database, String dataset, Object frequency) {
        return Boolean.TRUE.equals(SqliteAccess.transaction(database,true,connection -> {
            try (var statement = connection.prepareStatement(
                    "SELECT 1 FROM datasets d, json_each(d.body,'$.frequencies') f WHERE d.id=? AND f.value=? LIMIT 1")) {
                statement.setString(1,dataset);
                statement.setObject(2,frequency);
                try (var rows = statement.executeQuery()) { return rows.next(); }
            }
        }));
    }

    @Override
    public Set<String> operations() {
        return Set.of("registry.initialize", "registry.dataset", "registry.datasets", "registry.register", "registry.register_default",
                "registry.subscription", "registry.subscriptions", "registry.subscription_put", "registry.subscription_update",
                "registry.subscription_delete", "registry.subscription_packages", "registry.subscription_packages_put",
                "registry.subscription_schedule");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        if (operation.equals("registry.initialize")) return SqliteAccess.initialize(args.get("path"));
        return SqliteAccess.transaction(args.get("path"), READS.contains(operation), connection -> switch (operation) {
            case "registry.dataset" -> dataset(connection, args.get("id"));
            case "registry.datasets" -> datasets(connection);
            case "registry.register", "registry.register_default" -> register(connection, args, operation.endsWith("default"));
            case "registry.subscription" -> subscription(connection, args.get("id"));
            case "registry.subscriptions" -> subscriptions(connection);
            case "registry.subscription_put" -> subscriptionPut(connection, args);
            case "registry.subscription_update" -> subscriptionUpdate(connection, args);
            case "registry.subscription_schedule" -> subscriptionSchedule(connection, (java.util.List<?>) args.get("rows"));
            case "registry.subscription_delete" -> subscriptionDelete(connection, args);
            case "registry.subscription_packages" -> packageSelection(connection, args.get("id"));
            case "registry.subscription_packages_put" -> packageSelectionPut(connection,args.get("id"),args.get("packages"),mapper);
            default -> throw new IllegalArgumentException("Unknown registry operation");
        });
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
        var update = (Map<String, Object>) definitions.handle("schema.minute_view", request);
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

    private Object dataset(Connection connection, Object id) throws SQLException, JsonProcessingException {
        try (var statement = connection.prepareStatement("SELECT body FROM datasets WHERE id=?")) {
            statement.setObject(1, id);
            try (var rows = statement.executeQuery()) { return rows.next() ? schemaView(parse(rows.getString(1))) : null; }
        }
    }

    private Object datasets(Connection connection) throws SQLException, JsonProcessingException {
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
        String encoded = mapper.writeValueAsString(body);
        Object id = args.get("id");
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
            if (!changes.isEmpty() && Boolean.TRUE.equals(definitions.handle("schema.refresh", Map.of(
                    "changes", new ArrayList<>(changes), "id", id,
                    "previousFrequencies", saved.getOrDefault("frequencies", java.util.List.of()),
                    "frequencies", body.getOrDefault("frequencies", java.util.List.of()))))) {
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

    private Object subscriptions(Connection connection) throws SQLException, JsonProcessingException {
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

    private Object packageSelection(Connection connection, Object id) throws SQLException, JsonProcessingException {
        try (var statement = connection.prepareStatement("SELECT body FROM subscription_packages WHERE id=?")) {
            statement.setObject(1, id);
            try (var rows = statement.executeQuery()) {
                return rows.next() ? mapper.readValue(rows.getString(1), Object.class) : null;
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
