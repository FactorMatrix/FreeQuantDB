package org.freequantdb.modules.jobs;

import java.util.Map;

/**
 * Pluggable background job handler registered by owning business modules.
 * Adding a new job type only requires registering a Spring bean implementing this interface
 * without modifying {@link JobScheduler}.
 */
public interface JobHandler {
    /** Stable persisted job kind identifier stored in {@code service_jobs.kind}. */
    String kind();

    /** Whether successful completion should invalidate cached catalog/overview snapshots. */
    default boolean invalidatesInventory() {
        return true;
    }

    /** Execute one job payload and return a JSON-serializable result object. */
    Object execute(JobContext context, Map<String, Object> payload) throws Exception;
}
