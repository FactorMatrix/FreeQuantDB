package org.freequantdb.modules.easytier.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.network.NetworkProfiles;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.workbench.service.CatalogEdits;
import org.freequantdb.modules.workbench.service.CatalogMirrorSync;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;

/** Read the editable catalog component used by managed EasyTier profiles. */
@Service
public final class EasyTierPublicConfig {
    private static final int MAX_CATALOG = 32 * 1024 * 1024;
    private final ObjectReader json;
    private final NetworkProfiles profiles;
    private final CatalogMirrorSync mirror;
    private final CatalogEdits catalog;
    private final AsyncOperations jobs;
    private final ObjectMapper mapper;

    public EasyTierPublicConfig(ObjectMapper mapper, NetworkProfiles profiles, CatalogMirrorSync mirror,
                              CatalogEdits catalog, AsyncOperations jobs) {
        this.mapper = mapper;
        this.mirror = mirror;
        this.catalog = catalog;
        this.jobs = jobs;
        this.json = mapper.readerFor(Object.class).with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .with(StreamReadFeature.STRICT_DUPLICATE_DETECTION.mappedFeature());
        this.profiles = profiles;
    }

    @SdkOperation("network.read_public_config")
    public Object readPublicConfig(Map<String, Object> args) {
        return read(Path.of((String) args.get("directory")));
    }

    @SdkOperation("network.public_refresh_source")
    public Object publicRefreshSource(Map<String, Object> args) {
        return refreshSource(args);
    }

    @SdkOperation("network.fetch_public_config")
    public CompletableFuture<Map<String,Object>> fetchPublicConfig(Map<String, Object> args) {
        return jobs.submit(() -> {
                        try {
                            byte[] bytes = mirror.readComponent(null, args, "easytier.json");
                            Object config = json.readValue(bytes);
                            return Map.of("value", profiles.networkPublicConfig(java.util.Collections.singletonMap("config", config)));
                        } catch (IOException error) {
                            throw new IllegalArgumentException("无法读取公共组网目录：" + error.getMessage(), error);
                        }
                    });
    }

    @SdkOperation("network.store_public_config")
    public CompletableFuture<Map<String,Object>> storePublicConfig(Map<String, Object> args) {
        return jobs.submit(() -> {
                        try {
                            Object config = args.get("config");
                            catalog.replaceComponent(Path.of((String) args.get("root")), "easytier.json",
                                    mapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(config), (String) args.get("source"));
                            return Map.of("public_config", profiles.networkPublicSummary(Map.of("config", config)));
                        } catch (IOException error) {
                            throw new IllegalArgumentException("无法保存公共组网目录：" + error.getMessage(), error);
                        }
                    });
    }

    Object read(Path directory) {
        try {
            directory = directory.toAbsolutePath().normalize();
            boolean canonical = directory.getFileName() != null && directory.getFileName().toString().equals(".state");
            Path parent = canonical ? directory.getParent().resolve("catalog") : directory;
            Path path = parent.resolve(canonical ? "easytier.json" : "easytier-public.json");
            EasyTierPrivateFiles.directory(parent);
            Object content = json.readValue(EasyTierPrivateFiles.read(path, MAX_CATALOG, false, false));
            return content == null ? null : profiles.networkPublicConfig(Map.of("config", content));
        } catch (IOException | IllegalArgumentException error) {
            return null;
        }
    }

    private static Object refreshSource(Map<String, Object> args) {
        if (!Set.of("linux", "win32").contains(args.get("platform")))
            throw new IllegalArgumentException("EasyTier 组网管理需要 Linux 或 Windows。");
        if (!(args.get("options") instanceof Map<?, ?> options) || !Set.of("source").containsAll(options.keySet()))
            throw new IllegalArgumentException("刷新公共组网配置只接受目录源参数。");
        try {
            EasyTierPrivateFiles.directory(Path.of((String) args.get("directory")));
        } catch (IOException error) {
            throw new IllegalArgumentException("组网配置目录必须位于当前数据根目录。", error);
        }
        Object selected;
        if (options.containsKey("source")) selected = options.get("source");
        else if (args.get("record") instanceof Map<?, ?> record && Boolean.TRUE.equals(record.get("manual"))) {
            selected = record.get("refresh_source");
            if (selected == null) return null;
        } else selected = args.get("default_source");
        if (!(selected instanceof String source) || source.isBlank())
            throw new IllegalArgumentException("请提供一个本地或 HTTP(S) 公共组网目录源。");
        return source.strip();
    }
}
