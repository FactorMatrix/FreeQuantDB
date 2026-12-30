package org.freequantdb.modules.catalog.service;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import org.freequantdb.infrastructure.easytier.OverlayCatalogPort;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.springframework.stereotype.Component;

/** Bridges {@link OverlayCatalogPort} to {@code modules.catalog} without leaking catalog types into infrastructure. */
@Component
public final class CatalogOverlayAdapter implements OverlayCatalogPort {
    private final CatalogMirrorSync mirror;
    private final CatalogEdits edits;
    private final CatalogManifest manifest;

    public CatalogOverlayAdapter(CatalogMirrorSync mirror, CatalogEdits edits, CatalogManifest manifest) {
        this.mirror = mirror;
        this.edits = edits;
        this.manifest = manifest;
    }

    @Override
    public byte[] readCatalogComponent(Map<String, Object> args, String componentName) throws IOException {
        return mirror.readComponent(null, args, componentName);
    }

    @Override
    public void replaceCatalogComponent(Path root, String componentName, byte[] content, String source) throws IOException {
        edits.replaceComponent(root, componentName, content, source);
    }

    @Override
    public void validatePackageDescriptorPath(Object packagePath) {
        manifest.manifestIdentity(Map.of("path", packagePath));
    }
}
