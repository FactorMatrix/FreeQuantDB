package org.freequantdb.infrastructure.execution;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.function.Consumer;
import org.springframework.stereotype.Service;

/** Central entry point routing whole batch tasks to either LocalExecutor or SshExecutor. */
@Service
public final class ExecutionRouter {
    public static final String FALLBACK_VERSION = "0.2.9";
    private final ObjectMapper mapper;

    public ExecutionRouter(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public String currentVersion() {
        String override = System.getenv("FQDB_VERSION_OVERRIDE");
        if (override != null && !override.isBlank()) return override.strip().replaceFirst("^v", "");
        String impl = ExecutionRouter.class.getPackage().getImplementationVersion();
        if (impl != null && !impl.isBlank()) return impl.strip().replaceFirst("^v", "");
        return FALLBACK_VERSION;
    }

    public ExecutionConfig config(Map<String, Object> settings) {
        return ExecutionConfig.fromSettings(settings);
    }

    public SshExecutor ssh(ExecutionConfig config) {
        return new SshExecutor(config, mapper, currentVersion());
    }

    public Map<String, Object> executeRemote(
            ExecutionConfig config,
            String operation,
            Map<String, Object> payload,
            Duration timeout,
            Consumer<Map<String, Object>> onProgress) {
        return ssh(config).execute(operation, payload, timeout, onProgress);
    }

    public Map<String, Object> probe(ExecutionConfig config, Path localRoot) {
        return ssh(config).probe(readRootId(localRoot));
    }

    public Map<String, Object> installWorker(ExecutionConfig config, Path localJar) throws IOException {
        return ssh(config).installWorker(localJar);
    }

    public static String readRootId(Path root) {
        Path marker = root.resolve(".state/root-id.json");
        try {
            if (!Files.isRegularFile(marker)) return null;
            return Files.readString(marker).strip().replaceAll("^\"|\"$", "");
        } catch (IOException ignored) {
            return null;
        }
    }

    public static Path currentJarPath() {
        String prop = System.getProperty("fqdb.service.jar");
        if (prop != null && !prop.isBlank()) return Path.of(prop.strip());
        try {
            var source = ExecutionRouter.class.getProtectionDomain().getCodeSource();
            if (source != null && source.getLocation() != null) {
                Path candidate = Path.of(source.getLocation().toURI());
                if (Files.isRegularFile(candidate) && candidate.toString().endsWith(".jar")) return candidate;
            }
        } catch (Exception ignored) {}
        String cp = System.getProperty("java.class.path");
        if (cp != null && !cp.contains(java.io.File.pathSeparator) && cp.endsWith(".jar")) {
            Path candidate = Path.of(cp);
            if (Files.isRegularFile(candidate)) return candidate;
        }
        return null;
    }
}
