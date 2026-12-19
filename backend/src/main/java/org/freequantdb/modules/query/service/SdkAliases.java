package org.freequantdb.modules.query.service;

import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.sqlite.RootFileLock;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.query.dto.SdkRequests;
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

    public SdkAliases(ObjectMapper json, RegistryStorage registry) {
        this.json = json;
        this.registry = registry;
    }

    @SdkOperation("sdk.register_alias")
    public Object registerAlias(Map<String,Object> args) {
        return sdkAliases(Step.REGISTER_ALIAS, args);
    }

    @SdkOperation("sdk.resolve_request")
    public Object resolveRequest(Map<String,Object> args) {
        return sdkAliases(Step.RESOLVE_REQUEST, args);
    }

    @SdkOperation("sdk.schema_id")
    public Object schemaId(Map<String,Object> args) {
        return sdkAliases(Step.SCHEMA_ID, args);
    }

    private enum Step {
        REGISTER_ALIAS, RESOLVE_REQUEST, SCHEMA_ID
    }

    private Object sdkAliases(Step op, Map<String,Object> args) {
        try {
            Path root = Path.of((String) args.get("root")).toRealPath();
            Path file = LocalFileEvidence.checked(root, ".state/state/query-aliases.json");
            if (op == Step.REGISTER_ALIAS) return register(root, file, args);
            Object name = args.get("dataset");
            Map<String,Object> alias = name instanceof String text && !text.contains("/") ? read(file).get(text) : null;
            if (op == Step.SCHEMA_ID) return alias == null ? name : alias.get("dataset");
            var request = new LinkedHashMap<>(args);
            request.put("alias", alias);
            return SdkRequests.request(request);
        } catch (IOException e) {
            throw new UncheckedIOException(e.getMessage(), e);
        }
    }

    private Map<String, Map<String,Object>> read(Path file) throws IOException {
        try (var input = Files.newInputStream(file, LinkOption.NOFOLLOW_LINKS)) {
            return json.readValue(input, new TypeReference<>() {});
        } catch (NoSuchFileException absent) {
            return new LinkedHashMap<>();
        }
    }

    @SuppressWarnings("unchecked")
    private Object register(Path root, Path file, Map<String,Object> args) throws IOException {
        String name = (String) SdkRequests.aliasName(args.get("name"));
        var guard = new WorkerRoot(root);
        var db = LocalFileEvidence.checked(root, ".state/state/index.sqlite3");
        var schema = (Map<String,Object>) registry.registryDataset(Map.of("path", db.toString(), "id", args.get("dataset")));
        if (schema == null) throw new IllegalArgumentException("Unregistered dataset: " + args.get("dataset"));
        var declaration = new HashMap<>(args);
        declaration.put("frequencies", schema.get("frequencies"));
        var target = SdkRequests.alias(declaration);
        try (var ignored = RootFileLock.acquire(LocalFileEvidence.checked(root, ".state/state/query-aliases.json.lock"))) {
            guard.checked();
            var aliases = read(file);
            aliases.put(name, target);
            FileOperations.writeAtomic(file, json.writeValueAsBytes(aliases), false);
        }
        return target;
    }
}
