package org.freequantdb.modules.query.service;

import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.sqlite.RootFileLock;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.query.dto.SdkRequests;
import org.freequantdb.modules.query.dto.SdkRequests.Alias;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.*;
import java.util.*;

@Service
public final class SdkAliases {
    private final ObjectMapper json;
    private final DatasetRegistryApi registry;
    private final LocalCatalogFiles catalog;

    public SdkAliases(ObjectMapper json, DatasetRegistryApi registry, LocalCatalogFiles catalog) {
        this.catalog = catalog;
        this.json = json;
        this.registry = registry;
    }

    @SdkOperation("sdk.register_alias")
    public Object registerAlias(Map<String,Object> args) {
        try {
            Path root = Path.of((String)args.get("root")).toRealPath();
            return register(root, aliasFile(root), args);
        } catch (IOException e) { throw new UncheckedIOException(e.getMessage(), e); }
    }

    @SdkOperation("sdk.resolve_request")
    public SdkRequests.Window resolveRequest(Map<String,Object> args) {
        try {
            Path root = Path.of((String)args.get("root")).toRealPath();
            String dataset = (String)args.get("dataset");
            var alias = lookup(root, dataset);
            String scope = alias == null ? dataset : alias.scope();
            return SdkRequests.request(scope, (String)args.get("start"), (String)args.get("end"));
        } catch (IOException error) { throw new UncheckedIOException(error); }
    }

    @SdkOperation("sdk.schema_id")
    public String schemaId(Map<String,Object> args) {
        try {
            Path root = Path.of((String)args.get("root")).toRealPath();
            String id = (String)args.get("dataset");
            var alias = lookup(root, id);
            if (alias == null) return id;
            return registered(root, alias.dataset(), alias.frequency()) ? alias.dataset() : alias.scope();
        } catch (IOException error) { throw new UncheckedIOException(error); }
    }

    private boolean registered(Path root, String id, String frequency) throws IOException {
        var db = LocalFileEvidence.checked(root,".state/state/index.sqlite3");
        return registry.isFrequencyDeclared(db.toString(), id, frequency);
    }

    private static Path aliasFile(Path root) throws IOException {
        return LocalFileEvidence.checked(root, ".state/state/query-aliases.json");
    }

    private Alias lookup(Path root, String name) throws IOException {
        return name != null && !name.contains("/") ? read(aliasFile(root)).get(name) : null;
    }

    private Map<String, Alias> read(Path file) throws IOException {
        try (var input = Files.newInputStream(file, LinkOption.NOFOLLOW_LINKS)) {
            return json.readValue(input, new TypeReference<>() {});
        } catch (NoSuchFileException absent) {
            return new LinkedHashMap<>();
        }
    }

    @SuppressWarnings("unchecked")
    private Alias register(Path root, Path file, Map<String,Object> args) throws IOException {
        String name = SdkRequests.aliasName(args.get("name"));
        var guard = new WorkerRoot(root);
        var db = LocalFileEvidence.checked(root, ".state/state/index.sqlite3");
        String rawDataset = (String) args.get("dataset");
        String rawFreq = args.get("frequency") instanceof String f ? f : "";
        String targetScope = args.get("scope") instanceof String s && !s.isBlank()
                ? s : (rawFreq.isEmpty() ? rawDataset : rawDataset + "/" + rawFreq);
        var validScope = org.freequantdb.modules.catalog.model.CatalogManifest.validateScope(targetScope);
        boolean existsInCatalog = catalog.descendantScopes(root, validScope).contains(validScope);
        var schema = (Map<String,Object>) registry.registryDataset(Map.of("path", db.toString(), "id", rawDataset != null ? rawDataset : validScope));
        boolean existsInRegistry = schema != null
                && (rawFreq.isEmpty()
                    || (schema.get("frequencies") instanceof List<?> declared && declared.contains(rawFreq)));
        if (!existsInCatalog && !existsInRegistry) {
            throw new IllegalArgumentException(schema == null
                    ? "Unregistered dataset: " + validScope
                    : "Alias target scope is not declared by its dataset: " + validScope);
        }
        var target = new Alias(rawDataset != null && !rawDataset.isBlank() ? rawDataset : validScope, rawFreq);
        try (var ignored = RootFileLock.acquire(LocalFileEvidence.checked(root, ".state/state/query-aliases.json.lock"))) {
            guard.checked();
            var aliases = read(file);
            aliases.put(name, target);
            FileOperations.writeAtomic(file, json.writeValueAsBytes(aliases), false);
        }
        return target;
    }
}
