package org.freequantdb.modules.catalog.repository;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Optional;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.springframework.stereotype.Repository;

/** Reads optional sibling descriptor files (schema.json, state.json, README.md) within validated catalog dataset directories. */
@Repository
public class DatasetCompanionRepository {
    public static final int MAX_SCHEMA_BYTES = 1024 * 1024;
    public static final int MAX_STATE_BYTES = 64 * 1024;
    public static final String SCHEMA_FILE = "schema.json";
    public static final String STATE_FILE = "state.json";
    public static final String README_FILE = "README.md";

    public Optional<byte[]> readSchema(Path root, String scope) throws IOException {
        return readFile(root, scope, SCHEMA_FILE, MAX_SCHEMA_BYTES);
    }

    public Optional<byte[]> readState(Path root, String scope) throws IOException {
        return readFile(root, scope, STATE_FILE, MAX_STATE_BYTES);
    }

    public boolean hasReadme(Path root, String scope) throws IOException {
        CatalogManifest.datasetIdentity(scope + "/index.json");
        Path target = LocalFileEvidence.checked(root, "catalog/" + scope + "/" + README_FILE);
        return Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS);
    }

    private Optional<byte[]> readFile(Path root, String scope, String filename, int maxBytes) throws IOException {
        CatalogManifest.datasetIdentity(scope + "/index.json");
        Path target = LocalFileEvidence.checked(root, "catalog/" + scope + "/" + filename);
        try {
            if (!Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS)) return Optional.empty();
            long size = Files.size(target);
            if (size > maxBytes) {
                throw new IllegalArgumentException(filename + " exceeds maximum size of " + maxBytes + " bytes");
            }
            return Optional.of(Files.readAllBytes(target));
        } catch (NoSuchFileException missing) {
            return Optional.empty();
        }
    }
}
