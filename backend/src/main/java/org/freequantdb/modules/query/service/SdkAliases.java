package org.freequantdb.modules.query.service;

import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.sqlite.RootFileLock;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.query.dto.SdkRequests;
import org.freequantdb.modules.query.dto.SdkRequests.Alias;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.repository.RegistryStorage;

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
    private final RegistryStorage registry;
    private final LocalCatalogFiles catalog;

    public SdkAliases(ObjectMapper json, RegistryStorage registry, LocalCatalogFiles catalog) {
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
            if (scope != null && catalog.declaration(root, scope) == null && scope.split("/", -1).length == 3) {
                var freqs = catalog.frequencies(root, scope);
                if (!freqs.isEmpty() || registered(root, scope, "1d")) {
                    scope += "/" + defaultFrequency(root, scope);
                }
            }
            return SdkRequests.request(scope, (String)args.get("start"), (String)args.get("end"));
        } catch (IOException error) { throw new UncheckedIOException(error); }
    }

    private String defaultFrequency(Path root, String dataset) throws IOException {
        var frequencies = catalog.frequencies(root, dataset);
        if (frequencies.isEmpty() || frequencies.contains("1d") || registered(root, dataset, "1d"))
            return "1d";
        if (frequencies.size() != 1)
            throw new IllegalArgumentException("Multiple catalog frequencies, specify dataset/frequency");
        return frequencies.get(0);
    }

    private static boolean registered(Path root, String id, String frequency) throws IOException {
        var db = LocalFileEvidence.checked(root,".state/state/index.sqlite3");
        return RegistryStorage.declaresFrequency(db.toString(), id, frequency);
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
        var schema = (Map<String,Object>) registry.registryDataset(Map.of("path", db.toString(), "id", args.get("dataset")));
        var frequencies = new LinkedHashSet<>(catalog.frequencies(root,(String)args.get("dataset")));
        if (schema != null && schema.get("frequencies") instanceof List<?> declared)
            declared.forEach(f -> frequencies.add((String)f));
        if (frequencies.isEmpty()) throw new IllegalArgumentException("Unregistered dataset: " + args.get("dataset"));
        var target = SdkRequests.alias((String)args.get("dataset"), (String)args.get("frequency"), frequencies);
        try (var ignored = RootFileLock.acquire(LocalFileEvidence.checked(root, ".state/state/query-aliases.json.lock"))) {
            guard.checked();
            var aliases = read(file);
            aliases.put(name, target);
            FileOperations.writeAtomic(file, json.writeValueAsBytes(aliases), false);
        }
        return target;
    }
}
