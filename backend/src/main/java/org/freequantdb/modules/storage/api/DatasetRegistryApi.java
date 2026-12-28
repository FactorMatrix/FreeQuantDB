package org.freequantdb.modules.storage.api;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/**
 * Public API for dataset contract and subscription metadata persistence.
 * External modules must depend on this interface instead of {@code modules.storage.repository}.
 */
public interface DatasetRegistryApi {
    boolean isFrequencyDeclared(String database, String dataset, Object frequency);
    void installDefaults(String path);
    Map<String, String> patterns(String database, String id);
    Map<String, Object> dataset(String database, String id);
    List<Map<String, Object>> datasets(String database);

    Object registryInitialize(Map<String, Object> args);
    Object registryDataset(Map<String, Object> args);
    Object registryDatasets(Map<String, Object> args);
    Object registryRegister(Map<String, Object> args);
    Object registerDefault(Map<String, Object> args);

    Object registrySubscription(Map<String, Object> args);
    List<Map<String, Object>> registrySubscriptions(Map<String, Object> args);
    Object registrySubscriptionPut(Map<String, Object> args);
    Object registrySubscriptionUpdate(Map<String, Object> args);
    Object registrySubscriptionDelete(Map<String, Object> args);
    Map<String, String> subscriptionPackages(Map<String, Object> args);
    Object subscriptionPackagesPut(Map<String, Object> args);
    Object registrySubscriptionSchedule(Map<String, Object> args);

    Object putPackageSelection(Connection connection, Object id, Object packages, ObjectMapper mapper)
            throws SQLException, JsonProcessingException;
}
