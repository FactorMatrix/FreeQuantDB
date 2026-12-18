package org.freequantdb.modules.easytier.service;

import org.freequantdb.infrastructure.network.NetworkProfiles;
import org.freequantdb.modules.catalog.model.CatalogManifest;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;
import org.tomlj.Toml;
import org.tomlj.TomlArray;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Component
final class EasyTierHostProfileFiles {
    private static final List<String> FIELDS = List.of("virtual_ip", "bootstrap", "public_bootstrap", "auth_mode",
            "credentials", "instance_dir", "peer_file", "catalog", "package", "public_network");
    private static final List<String> PATH_FIELDS = List.of("credentials", "instance_dir", "peer_file", "catalog");
    private static final int MAX_SIZE = 32 * 1024 * 1024;
    private static final SecureRandom RANDOM = new SecureRandom();
    private final ObjectMapper mapper;
    private final NetworkProfiles rules;
    private final EasyTierPublicConfig publicConfig;
    private final CatalogManifest manifest;

    EasyTierHostProfileFiles(ObjectMapper mapper, NetworkProfiles rules, EasyTierPublicConfig publicConfig, CatalogManifest manifest) {
        this.mapper = mapper;
        this.rules = rules;
        this.publicConfig = publicConfig;
        this.manifest = manifest;
    }

    record Document(Path path, String name, Map<String, Object> profile) {}

    Document read(Path path) throws IOException {
        byte[] data = EasyTierPrivateFiles.read(path, MAX_SIZE, false, false);
        var decoded = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(data));
        var toml = Toml.parse(decoded.toString());
        if (toml.hasErrors()) throw new IllegalArgumentException("组网配置 TOML 格式有误。");
        var profile = new LinkedHashMap<String, Object>();
        for (String key : toml.keySet()) {
            Object value = toml.get(List.of(key));
            profile.put(key, value instanceof TomlArray array ? array.toList() : value);
        }
        String name = profile.containsKey("display_name") ? name(profile.remove("display_name")) : null;
        return new Document(path, name, profile);
    }

    String name(Object value) {
        return (String) rules.handle("network.display_name", Collections.singletonMap("value", value));
    }

    @SuppressWarnings("unchecked")
    Map<String, Object> publicAt(Path directory) {
        return (Map<String, Object>) publicConfig.read(directory);
    }

    Object summary(Map<String, Object> config) {
        return rules.handle("network.public_summary", Collections.singletonMap("config", config));
    }

    Object request(String action, Map<String, Object> input, String platform) {
        var facts = new LinkedHashMap<String, Object>();
        facts.put("action", action);
        facts.put("fields", List.copyOf(input.keySet()));
        facts.put("platform", platform);
        if (input.containsKey("role")) facts.put("role", input.get("role"));
        facts.put("canGenerate", input.get("profile") instanceof Map<?, ?> p && !p.containsKey("credentials"));
        return rules.handle("network.profile_request", facts);
    }

    String roleError(Map<String, Object> profile, String role) {
        var facts = new LinkedHashMap<String, Object>();
        facts.put("fields", List.copyOf(profile.keySet()));
        facts.put("public", Boolean.TRUE.equals(profile.get("public_network")));
        facts.put("role", role);
        return (String) rules.handle("network.role_error", facts);
    }

    String configError(Map<String, Object> p, Map<String, Object> publicInfo) {
        return (String) rules.handle("network.configuration_error", Map.of(
                "public", Boolean.TRUE.equals(p.get("public_network")),
                "subnet", publicInfo != null && publicInfo.containsKey("ipv4_subnet"),
                "available", publicInfo != null && publicInfo.get("bootstrap") instanceof List<?> list && !list.isEmpty(),
                "custom", p.get("bootstrap") instanceof List<?> list && !list.isEmpty(),
                "usePublic", Boolean.TRUE.equals(p.get("public_bootstrap"))));
    }

    Map<String, Object> validate(Map<String, Object> profile, Path directory, Map<String, Object> publicInfo,
                                 boolean requireBootstrap, boolean named, boolean resolve) throws IOException {
        var p = new LinkedHashMap<>(profile);
        if (named) p.putIfAbsent("instance_dir", directory.getParent().toString());
        Object mode = rules.handle("network.profile_form", Map.of("profile", p));
        if (p.containsKey("package")) {
            try {
                manifest.handle("manifest.identity", Map.of("path", p.get("package")));
            } catch (IllegalArgumentException error) {
                throw new IllegalArgumentException("下载包需要填写目录中 .parquet.json 描述符的相对路径。");
            }
        }
        String error = configError(p, publicInfo);
        if (requireBootstrap && error != null) throw new IllegalArgumentException(error);
        for (String key : PATH_FIELDS) {
            if (p.containsKey(key)) {
                Path path = directory.resolve((String) p.get(key));
                p.put(key, resolve ? path.toFile().getCanonicalPath() : path.toString());
            }
        }
        if (p.containsKey("public_network")) {
            if (publicInfo != null && publicInfo.containsKey("ipv4_subnet")) {
                p.put("bootstrap", publicInfo.get("bootstrap"));
                p.put("public_config", publicInfo);
            }
        } else {
            rules.handle("network.virtual_ip", Map.of("value", p.get("virtual_ip")));
            boolean usePublic = Boolean.TRUE.equals(p.get("public_bootstrap"));
            var endpoints = new ArrayList<>((List<?>) rules.handle("network.bootstrap", Map.of(
                    "endpoints", p.getOrDefault("bootstrap", List.of()), "allowEmpty", usePublic)));
            if (usePublic && publicInfo != null && publicInfo.get("bootstrap") instanceof List<?> extras && !extras.isEmpty()) {
                var combined = new ArrayList<Object>(endpoints);
                combined.addAll(extras);
                p.put("bootstrap", rules.handle("network.bootstrap", Map.of("endpoints", combined)));
            } else {
                p.put("bootstrap", endpoints);
            }
            p.put("auth_mode", mode);
            if (p.get("credentials").equals(p.get("peer_file")))
                throw new IllegalArgumentException("节点文件和入网凭据文件需要分别保存。");
        }
        return p;
    }

    byte[] serialize(Map<String, Object> profile, String name) throws IOException {
        var document = new StringBuilder();
        if (name != null) append(document, "display_name", name);
        for (String key : FIELDS) if (profile.containsKey(key)) append(document, key, profile.get(key));
        return document.toString().getBytes(StandardCharsets.UTF_8);
    }

    byte[] credentials(Map<String, Object> auth) throws IOException {
        rules.handle("network.host_auth", Map.of("fields", List.copyOf(auth.keySet()),
                "text", auth.values().stream().allMatch(NetworkProfiles::text)));
        var document = new StringBuilder();
        append(document, "network_name", auth.get("network_name"));
        Object secret = auth.get("network_secret");
        if (secret == null) {
            byte[] bytes = new byte[32];
            RANDOM.nextBytes(bytes);
            secret = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
        }
        append(document, "network_secret", secret);
        return document.toString().getBytes(StandardCharsets.UTF_8);
    }

    private void append(StringBuilder output, String key, Object value) throws IOException {
        output.append(key).append(" = ").append(mapper.writeValueAsString(value)).append('\n');
    }

    static void writePair(Path profile, byte[] fields, Path credentials, byte[] privateFields) throws IOException {
        EasyTierPrivateFiles.write(credentials, privateFields, true);
        try {
            EasyTierPrivateFiles.write(profile, fields, true);
        } catch (IOException | RuntimeException error) {
            // Only retain the secret if this profile was actually published.
            if (error instanceof java.nio.file.FileAlreadyExistsException || Files.notExists(profile, LinkOption.NOFOLLOW_LINKS))
                Files.deleteIfExists(credentials);
            throw error;
        }
    }
}
