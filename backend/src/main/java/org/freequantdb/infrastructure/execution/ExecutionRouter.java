package org.freequantdb.infrastructure.execution;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipInputStream;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.infrastructure.sqlite.MountedStorage;
import org.springframework.stereotype.Service;

/**
 * Unified data-side execution router.
 *
 * <p>Both local mode and SSH data-local mode invoke the exact same business handler implementation;
 * only execution location differs (in-process on {@code localRoot} vs over one SSH session on the
 * remote storage host via {@code DataLocalWorker}). Never silently falls back to SMB on SSH error.
 */
@Service
public final class ExecutionRouter {
    public static final String FALLBACK_VERSION = "0.2.9";
    private static final long CONFIG_CACHE_TTL_NANOS = 2_000_000_000L;
    private static final TypeReference<Map<String, Object>> OBJECT = new TypeReference<>() {};

    @FunctionalInterface
    public interface LocalHandler {
        Map<String, Object> execute(
                Path root,
                Map<String, Object> payload,
                int ioConcurrency,
                Consumer<Map<String, Object>> onProgress) throws IOException;
    }

    private record CachedConfig(List<Number> stamp, ExecutionConfig config, long checkedAt) {}
    private record CachedJarPlatforms(long size, long mtime, Set<String> platforms) {}

    private final ObjectMapper mapper;
    private final Map<Path, CachedConfig> configCache = new ConcurrentHashMap<>();
    private final Map<Path, CachedJarPlatforms> jarPlatformCache = new ConcurrentHashMap<>();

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

    /**
     * Resolve effective execution configuration for {@code localRoot}.
     * Uses {@code explicit} when provided; otherwise reads {@code .state/config.json} with a
     * short stamp-validated cache so every entry point automatically honors SSH mode.
     */
    public ExecutionConfig resolveConfig(Path localRoot, ExecutionConfig explicit) {
        if (explicit != null) return explicit;
        if (localRoot == null) return ExecutionConfig.local();
        Path configFile = localRoot.toAbsolutePath().normalize().resolve(".state/config.json");
        long now = System.nanoTime();
        CachedConfig cached = configCache.get(configFile);
        if (cached != null && now - cached.checkedAt() < CONFIG_CACHE_TTL_NANOS) {
            return cached.config();
        }
        try {
            List<Number> stamp = LocalFileEvidence.stamp(configFile);
            if (stamp == null) {
                configCache.put(configFile, new CachedConfig(List.of(), ExecutionConfig.local(), now));
                return ExecutionConfig.local();
            }
            if (cached != null && stamp.equals(cached.stamp())) {
                configCache.put(configFile, new CachedConfig(stamp, cached.config(), now));
                return cached.config();
            }
            Map<String, Object> raw = mapper.readValue(Files.readAllBytes(configFile), OBJECT);
            ExecutionConfig parsed = ExecutionConfig.fromSettings(raw);
            configCache.put(configFile, new CachedConfig(stamp, parsed, now));
            return parsed;
        } catch (IOException | RuntimeException unreadable) {
            return ExecutionConfig.local();
        }
    }

    /** Invalidate cached root execution configuration immediately after settings changes. */
    public void invalidateConfig(Path localRoot) {
        if (localRoot == null) return;
        configCache.remove(localRoot.toAbsolutePath().normalize().resolve(".state/config.json"));
    }

    public SshExecutor ssh(ExecutionConfig config) {
        return new SshExecutor(config, mapper, currentVersion(), this);
    }

    /**
     * Unified execution entry point: invokes {@code localHandler} directly in local mode OR when
     * {@code localRoot} is already backed by the same local physical filesystem on this execution
     * node (avoiding unnecessary loopback SSH when multiple hosts share one {@code .state/config.json}).
     * Otherwise dispatches {@code operation} to the remote {@code DataLocalWorker} over SSH without
     * silent fallback on error.
     */
    public Map<String, Object> execute(
            ExecutionConfig explicitConfig,
            Path localRoot,
            String operation,
            Map<String, Object> payload,
            Duration timeout,
            Consumer<Map<String, Object>> onProgress,
            LocalHandler localHandler) throws IOException {
        ExecutionConfig effective = resolveConfig(localRoot, explicitConfig);
        Map<String, Object> safePayload = payload == null ? Map.of() : payload;
        if (shouldExecuteRemotely(effective, localRoot)) {
            var enriched = new LinkedHashMap<String, Object>(safePayload);
            if (!enriched.containsKey("expected_root_id")) {
                String rootId = readRootId(localRoot);
                if (rootId != null) enriched.put("expected_root_id", rootId);
            }
            return ssh(effective).execute(operation, enriched, timeout, onProgress);
        }
        Path realRoot = localRoot.toRealPath();
        return localHandler.execute(realRoot, safePayload, effective.ioConcurrency(), onProgress);
    }

    /**
     * Decide whether to dispatch over SSH based on explicit configuration, the actual backing
     * filesystem of {@code localRoot}, and directory/mount identity — never by hostname or IP.
     */
    public static boolean shouldExecuteRemotely(ExecutionConfig config, Path localRoot) {
        if (config == null || !config.isSsh()) return false;
        return !isDataLocalToCurrentNode(localRoot, config);
    }

    /**
     * Return {@code true} iff {@code localRoot} already resides on a local (non-network)
     * filesystem matching {@code config.remoteRoot()} on the current execution node.
     */
    public static boolean isDataLocalToCurrentNode(Path localRoot, ExecutionConfig config) {
        if (localRoot == null || config == null || !config.isSsh()) return true;
        MountedStorage.MountInfo mount = MountedStorage.inspect(localRoot);
        if (mount.network()) return false;

        String remoteRootStr = config.remoteRoot();
        if (remoteRootStr == null || remoteRootStr.isBlank()) return false;

        // 1. Direct same-node filesystem identity check (same device + inode, symlink-safe).
        try {
            Path remotePath = Path.of(remoteRootStr);
            if (remotePath.isAbsolute() && Files.isDirectory(remotePath) && Files.isSameFile(localRoot, remotePath)) {
                return true;
            }
        } catch (IOException | RuntimeException ignored) {
            // Remote path does not exist locally or uses a different OS path syntax.
        }

        // 2. Container bind-mount on the data host itself: non-network host filesystem whose
        //    mountinfo root subpath matches the configured remote_root path.
        if (!mount.filesystem().isEmpty()) {
            String mountRoot = mount.root() == null ? "" : mount.root().replace('\\', '/').replaceAll("/+$", "");
            String normalizedRemote = remoteRootStr.replace('\\', '/').replaceAll("/+$", "");
            if (!mountRoot.isEmpty() && !mountRoot.equals("/")
                    && (normalizedRemote.equals(mountRoot) || normalizedRemote.endsWith(mountRoot))) {
                return true;
            }
        }
        return false;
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
        if (root == null) return null;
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

    /** Normalize OS + CPU arch strings into canonical {@code <os>-<arch>} (e.g. {@code linux-x86_64}). */
    public static String normalizePlatform(String rawOs, String rawArch) {
        String osLower = rawOs == null ? "" : rawOs.strip().toLowerCase(Locale.ROOT);
        String os;
        if (osLower.contains("linux")) os = "linux";
        else if (osLower.contains("mac") || osLower.contains("darwin")) os = "darwin";
        else if (osLower.contains("win")) os = "windows";
        else os = osLower.isEmpty() ? "unknown" : osLower;

        String archLower = rawArch == null ? "" : rawArch.strip().toLowerCase(Locale.ROOT);
        String arch;
        if (archLower.equals("amd64") || archLower.equals("x86_64") || archLower.equals("x64")) arch = "x86_64";
        else if (archLower.equals("aarch64") || archLower.equals("arm64")) arch = "aarch64";
        else arch = archLower.isEmpty() ? "unknown" : archLower;

        return os + "-" + arch;
    }

    public static String localPlatform() {
        return normalizePlatform(System.getProperty("os.name"), System.getProperty("os.arch"));
    }

    /**
     * Inspect an executable FQDB fat JAR's bundled Parquet native codecs ({@code snappy-java},
     * {@code zstd-jni}) to determine which {@code <os>-<arch>} platforms it supports cleanly.
     */
    public Set<String> jarSupportedPlatforms(Path jar) {
        if (jar == null || !Files.isRegularFile(jar, LinkOption.NOFOLLOW_LINKS)) return Set.of();
        Path normalized = jar.toAbsolutePath().normalize();
        try {
            long size = Files.size(normalized);
            long mtime = Files.getLastModifiedTime(normalized).toMillis();
            CachedJarPlatforms cached = jarPlatformCache.get(normalized);
            if (cached != null && cached.size() == size && cached.mtime() == mtime) {
                return cached.platforms();
            }
            Set<String> snappyPlatforms = null;
            Set<String> zstdPlatforms = null;
            try (ZipFile zip = new ZipFile(normalized.toFile())) {
                var entries = zip.entries();
                while (entries.hasMoreElements()) {
                    ZipEntry entry = entries.nextElement();
                    String name = entry.getName();
                    if (!name.startsWith("BOOT-INF/lib/") || !name.endsWith(".jar")) continue;
                    String libName = name.substring("BOOT-INF/lib/".length());
                    if (libName.startsWith("snappy-java-")) {
                        snappyPlatforms = scanSnappyJar(zip.getInputStream(entry).readAllBytes());
                    } else if (libName.startsWith("zstd-jni-")) {
                        zstdPlatforms = scanZstdJar(zip.getInputStream(entry).readAllBytes());
                    }
                }
            }
            Set<String> supported = new LinkedHashSet<>();
            if (snappyPlatforms != null && zstdPlatforms != null) {
                supported.addAll(snappyPlatforms);
                supported.retainAll(zstdPlatforms);
            } else if (snappyPlatforms != null) {
                supported.addAll(snappyPlatforms);
            } else if (zstdPlatforms != null) {
                supported.addAll(zstdPlatforms);
            }
            Set<String> immutable = Set.copyOf(supported);
            jarPlatformCache.put(normalized, new CachedJarPlatforms(size, mtime, immutable));
            return immutable;
        } catch (IOException unreadable) {
            return Set.of();
        }
    }

    public boolean jarSupportsPlatform(Path jar, String targetPlatform) {
        if (jar == null || targetPlatform == null || targetPlatform.isBlank()) return false;
        Set<String> supported = jarSupportedPlatforms(jar);
        if (supported.isEmpty()) {
            // Non-Boot/unstripped test JAR: fall back to matching current JVM platform.
            return targetPlatform.equals(localPlatform());
        }
        return supported.contains(targetPlatform);
    }

    /**
     * Generically locate a Worker JAR compatible with {@code targetPlatform} without any host
     * hardcoding. Searches {@code FQDB_WORKER_JAR_DIR}, siblings of {@code explicitOrCurrentJar},
     * and {@code explicitOrCurrentJar} itself.
     */
    public Path resolveWorkerJar(Path explicitOrCurrentJar, String targetPlatform) {
        if (targetPlatform == null || targetPlatform.isBlank()) return explicitOrCurrentJar;
        List<Path> searchDirs = new ArrayList<>();
        String envDir = System.getenv("FQDB_WORKER_JAR_DIR");
        if (envDir != null && !envDir.isBlank()) {
            Path dir = Path.of(envDir.strip()).toAbsolutePath().normalize();
            if (Files.isDirectory(dir)) searchDirs.add(dir);
        }
        Path current = explicitOrCurrentJar != null ? explicitOrCurrentJar : currentJarPath();
        if (current != null) {
            Path parent = current.toAbsolutePath().normalize().getParent();
            if (parent != null && Files.isDirectory(parent) && !searchDirs.contains(parent)) {
                searchDirs.add(parent);
            }
        }
        String version = currentVersion();
        List<String> archAliases = targetPlatform.endsWith("-x86_64")
                ? List.of("x86_64", "amd64")
                : targetPlatform.endsWith("-aarch64")
                        ? List.of("aarch64", "arm64")
                        : List.of(targetPlatform.substring(targetPlatform.indexOf('-') + 1));
        String osPrefix = targetPlatform.contains("-")
                ? targetPlatform.substring(0, targetPlatform.indexOf('-'))
                : targetPlatform;

        // 1. Check explicitly named matching platform or universal JARs in candidate directories.
        for (Path dir : searchDirs) {
            List<String> preferredNames = new ArrayList<>();
            for (String arch : archAliases) {
                preferredNames.add("fqdb-core-" + version + "-" + osPrefix + "-" + arch + ".jar");
                preferredNames.add("fqdb-core-" + version + "-" + arch + ".jar");
                preferredNames.add("fqdb-core-" + osPrefix + "-" + arch + ".jar");
                preferredNames.add("fqdb-core-" + arch + ".jar");
            }
            preferredNames.add("fqdb-core-" + version + "-universal.jar");
            preferredNames.add("fqdb-core-universal.jar");
            preferredNames.add("fqdb-core-" + version + ".jar");
            preferredNames.add("fqdb-core.jar");
            for (String name : preferredNames) {
                Path candidate = dir.resolve(name);
                if (Files.isRegularFile(candidate, LinkOption.NOFOLLOW_LINKS)
                        && jarSupportsPlatform(candidate, targetPlatform)) {
                    return candidate;
                }
            }
        }

        // 2. Check the running/explicit JAR itself (works for same-arch or universal fat JARs).
        if (current != null && Files.isRegularFile(current, LinkOption.NOFOLLOW_LINKS)
                && jarSupportsPlatform(current, targetPlatform)) {
            return current;
        }

        // 3. Scan any fqdb-core*.jar in FQDB_WORKER_JAR_DIR for a compatible platform JAR.
        if (envDir != null && !envDir.isBlank()) {
            Path dir = Path.of(envDir.strip()).toAbsolutePath().normalize();
            if (Files.isDirectory(dir)) {
                try (var stream = Files.list(dir)) {
                    for (Path candidate : stream.sorted().toList()) {
                        String name = candidate.getFileName().toString();
                        if (name.startsWith("fqdb-core") && name.endsWith(".jar")
                                && Files.isRegularFile(candidate, LinkOption.NOFOLLOW_LINKS)
                                && jarSupportsPlatform(candidate, targetPlatform)) {
                            return candidate;
                        }
                    }
                } catch (IOException ignored) {
                    // Fall through to null.
                }
            }
        }
        return null;
    }

    private static Set<String> scanSnappyJar(byte[] nestedJar) throws IOException {
        var platforms = new LinkedHashSet<String>();
        try (var zin = new ZipInputStream(new ByteArrayInputStream(nestedJar))) {
            for (ZipEntry e; (e = zin.getNextEntry()) != null; ) {
                String n = e.getName();
                if (!n.startsWith("org/xerial/snappy/native/") || e.isDirectory()) continue;
                String[] parts = n.substring("org/xerial/snappy/native/".length()).split("/");
                if (parts.length >= 3) {
                    String os = parts[0];
                    if (os.equalsIgnoreCase("Linux-Musl")) os = "linux";
                    platforms.add(normalizePlatform(os, parts[1]));
                }
            }
        }
        return platforms;
    }

    private static Set<String> scanZstdJar(byte[] nestedJar) throws IOException {
        var platforms = new LinkedHashSet<String>();
        try (var zin = new ZipInputStream(new ByteArrayInputStream(nestedJar))) {
            for (ZipEntry e; (e = zin.getNextEntry()) != null; ) {
                String n = e.getName();
                if (e.isDirectory() || (!n.endsWith(".so") && !n.endsWith(".dll") && !n.endsWith(".dylib"))) continue;
                String[] parts = n.split("/");
                if (parts.length >= 3) {
                    platforms.add(normalizePlatform(parts[0], parts[1]));
                }
            }
        }
        return platforms;
    }
}
