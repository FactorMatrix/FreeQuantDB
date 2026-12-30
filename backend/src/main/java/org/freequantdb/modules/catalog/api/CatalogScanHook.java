package org.freequantdb.modules.catalog.api;

import java.io.IOException;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Dependency-inversion hook allowing catalog edits and mirror syncs to invoke local package
 * scanning under the catalog writer lock without coupling {@code modules.catalog} to {@code modules.storage}.
 */
public interface CatalogScanHook {
    Map<String, Object> scanUnderLock(Map<String, Object> args) throws IOException;

    /**
     * Execute a scan under the caller's already-held catalog writer lock, routing to the data
     * host when SSH execution is configured and streaming progress frames.
     */
    default Map<String, Object> scanUnderExistingLock(
            Map<String, Object> args, Consumer<Map<String, Object>> onProgress) throws IOException {
        return scanUnderLock(args);
    }
}
