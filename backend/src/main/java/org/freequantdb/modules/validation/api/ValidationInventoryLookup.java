package org.freequantdb.modules.validation.api;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/**
 * Dependency-inversion lookup SPI allowing {@code modules.validation} to read stored inventory
 * metadata without coupling directly to {@code modules.storage}.
 */
public interface ValidationInventoryLookup {
    Map<String, Object> entriesByHash(Path database, List<String> ids);

    Object activeHashForKey(Path database, Object key);
}
