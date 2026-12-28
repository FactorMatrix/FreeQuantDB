package org.freequantdb.modules.catalog.api;

import java.io.IOException;
import java.util.Map;

/**
 * Dependency-inversion hook allowing catalog edits and mirror syncs to invoke local package
 * scanning under the catalog writer lock without coupling {@code modules.catalog} to {@code modules.storage}.
 */
public interface CatalogScanHook {
    Map<String, Object> scanUnderLock(Map<String, Object> args) throws IOException;
}
