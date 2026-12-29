package org.freequantdb.infrastructure.easytier;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;

/**
 * Port interface inverting the dependency between {@code infrastructure.easytier} and
 * {@code modules.catalog} so the overlay infrastructure never depends directly on business modules.
 */
public interface OverlayCatalogPort {
    byte[] readCatalogComponent(Map<String, Object> args, String componentName) throws IOException;

    void replaceCatalogComponent(Path root, String componentName, byte[] content, String source) throws IOException;

    void validatePackageDescriptorPath(Object packagePath);
}
