package org.freequantdb.modules.upgrade.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.infrastructure.sqlite.RootFileLock;
import org.freequantdb.modules.upgrade.dto.UpgradeDtos.ReleaseInfo;
import org.freequantdb.modules.upgrade.model.InstallEnvironment;
import org.freequantdb.modules.upgrade.model.SemanticVersion;
import org.springframework.stereotype.Service;

/**
 * Coordinates version checks (6h cache on GitHub Releases), upgrade state persistence,
 * mutual exclusion, channel availability verification, and native upgrader invocation.
 */
@Service
public class UpgradeService {
    public static final long CHECK_INTERVAL_SECONDS = 6L * 3600L;
    private static final long TICK_MIN_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(60);
    private static final long HINT_CACHE_TTL_NANOS = TimeUnit.SECONDS.toNanos(30);
    private static final int LOG_TAIL_BYTES = 8192;
    private static final Set<String> ACTIVE_STATES =
            Set.of("starting", "stopping", "verifying", "installing", "restarting", "verifying_health", "rolling_back");
    private static final TypeReference<Map<String, Object>> OBJECT = new TypeReference<>() {};

    private record HintSnapshot(Path root, boolean container, long createdNanos, Map<String, Object> payload) {}

    private final ObjectMapper mapper;
    private final ReleaseFeedClient feed;
    private final HostUpdaterClient hostUpdater;
    private final AsyncOperations jobs;
    private final AtomicBoolean checking = new AtomicBoolean(false);
    private volatile long lastTickNanos;
    private volatile HintSnapshot hintCache;

    public UpgradeService(
            ObjectMapper mapper,
            ReleaseFeedClient feed,
            HostUpdaterClient hostUpdater,
            AsyncOperations jobs) {
        this.mapper = mapper;
        this.feed = feed;
        this.hostUpdater = hostUpdater;
        this.jobs = jobs;
    }

    public String currentVersion() {
        String override = System.getenv("FQDB_VERSION_OVERRIDE");
        if (override != null && !override.isBlank()) return SemanticVersion.parse(override).canonical();
        String impl = UpgradeService.class.getPackage().getImplementationVersion();
        if (impl != null && !impl.isBlank()) {
            try { return SemanticVersion.parse(impl).canonical(); }
            catch (IllegalArgumentException ignored) {}
        }
        return "0.2.9";
    }

    public InstallEnvironment environment(boolean container) {
        return InstallEnvironment.detect(System.getenv(), currentJarPath(), container);
    }

    public void onStartup(Path root) {
        try {
            Path progressFile = LocalFileEvidence.checked(root, ".state/state/upgrade.json");
            if (!Files.isRegularFile(progressFile)) return;
            Map<String, Object> progress = readJson(progressFile);
            String state = stringValue(progress.get("state"));
            if (state == null || !ACTIVE_STATES.contains(state)) return;
            String target = stringValue(progress.get("target_version"));
            String current = currentVersion();
            if (target != null && sameVersion(current, target)) {
                progress.put("state", "succeeded");
                progress.put("message", "已升级至 v" + current);
                progress.put("finished_at", Instant.now().toString());
                progress.put("error", null);
                writeJson(progressFile, progress);
                appendLog(root, "Startup reconciled upgrade to v" + current + " as succeeded");
                return;
            }
            Long helperPid = progress.get("helper_pid") instanceof Number n ? n.longValue() : null;
            boolean helperAlive = helperPid != null && helperPid > 0
                    && ProcessHandle.of(helperPid).filter(ProcessHandle::isAlive).isPresent();
            if (!helperAlive) {
                progress.put("state", "failed");
                if (stringValue(progress.get("error")) == null) {
                    progress.put("error", "升级进程已退出，当前仍为 v" + current);
                }
                progress.put("finished_at", Instant.now().toString());
                writeJson(progressFile, progress);
                appendLog(root, "Startup marked interrupted upgrade as failed (still v" + current + ")");
            }
        } catch (IOException | RuntimeException ignored) {
            /* Startup reconciliation must never block the service from opening. */
        }
    }

    public Map<String, Object> cachedHint(Path root, boolean container) {
        HintSnapshot snap = hintCache;
        long now = System.nanoTime();
        if (snap != null
                && snap.container() == container
                && snap.root().equals(root)
                && now - snap.createdNanos() < HINT_CACHE_TTL_NANOS) {
            return snap.payload();
        }
        return refreshHintCache(root, container, now);
    }

    public boolean isUpgradeActive(Path root, boolean container) {
        Map<String, Object> hint = refreshHintCache(root, container, System.nanoTime());
        String state = stringValue(hint.get("state"));
        return state != null && ACTIVE_STATES.contains(state);
    }

    private Map<String, Object> refreshHintCache(Path root, boolean container, long nowNanos) {
        String current = currentVersion();
        InstallEnvironment env = environment(container);
        Map<String, Object> cache = readSafe(root, ".state/state/upgrade-cache.json");
        Map<String, Object> progress = readProgress(root, env);
        ReleaseInfo release = decodeRelease(cache.get("release"));
        boolean available = isUpdateAvailable(current, release);
        var out = new LinkedHashMap<String, Object>();
        out.put("current_version", current);
        out.put("latest_version", release != null ? release.version() : null);
        out.put("update_available", available);
        out.put("state", progress != null ? stringValue(progress.get("state")) : "idle");
        out.put("install_mode", env.mode());
        out.put("can_self_upgrade", env.canSelfUpgrade());
        out.put("helper_connected", env.helperConnected());
        Map<String, Object> immutable = java.util.Collections.unmodifiableMap(out);
        hintCache = new HintSnapshot(root, container, nowNanos, immutable);
        return immutable;
    }

    public Map<String, Object> status(Path root, Map<String, Object> settings, boolean container) {
        String current = currentVersion();
        String channel = normalizeChannel(settings == null ? null : settings.get("upgrade_channel"));
        boolean autoUpgrade = settings != null && Boolean.TRUE.equals(settings.get("auto_upgrade"));
        InstallEnvironment env = environment(container);
        Map<String, Object> cache = readSafe(root, ".state/state/upgrade-cache.json");
        String cachedChannel = stringValue(cache.get("channel"));
        ReleaseInfo release = channel.equals(cachedChannel) ? decodeRelease(cache.get("release")) : null;
        boolean available = isUpdateAvailable(current, release);
        Map<String, Object> progress = readProgress(root, env);
        var out = new LinkedHashMap<String, Object>();
        out.put("current_version", current);
        out.put("latest_version", release != null ? release.version() : null);
        out.put("latest_tag", release != null ? release.tag() : null);
        out.put("prerelease", release != null && release.prerelease());
        out.put("update_available", available);
        out.put("release_url", release != null ? release.releaseUrl() : null);
        out.put("release_notes", release != null ? release.releaseNotes() : "");
        out.put("published_at", release != null ? release.publishedAt() : null);
        out.put("checked_at", stringValue(cache.get("checked_at")));
        out.put("check_error", channel.equals(cachedChannel) ? stringValue(cache.get("last_error")) : null);
        out.put("channel", channel);
        out.put("auto_upgrade", autoUpgrade);
        out.put("install_mode", env.mode());
        out.put("can_self_upgrade", env.canSelfUpgrade());
        out.put("helper_connected", env.helperConnected());
        out.put("upgrade_command", env.upgradeCommand());
        out.put("environment_detail", env.detail());
        out.put("progress", progress);
        out.put("log_tail", readLogTail(root));
        return out;
    }

    public Map<String, Object> check(Path root, Map<String, Object> settings, boolean container, boolean force) {
        String current = currentVersion();
        String channel = normalizeChannel(settings == null ? null : settings.get("upgrade_channel"));
        Map<String, Object> cache = readSafe(root, ".state/state/upgrade-cache.json");
        String cachedChannel = stringValue(cache.get("channel"));
        Instant checkedAt = parseInstant(stringValue(cache.get("checked_at")));
        boolean fresh = checkedAt != null
                && channel.equals(cachedChannel)
                && checkedAt.plusSeconds(CHECK_INTERVAL_SECONDS).isAfter(Instant.now());
        if (!force && fresh) {
            return status(root, settings, container);
        }
        String etag = channel.equals(cachedChannel) ? stringValue(cache.get("etag")) : null;
        ReleaseInfo previous = channel.equals(cachedChannel) ? decodeRelease(cache.get("release")) : null;
        var updated = new LinkedHashMap<String, Object>();
        updated.put("channel", channel);
        updated.put("checked_at", Instant.now().toString());
        try {
            ReleaseFeedClient.FetchResult fetched = feed.fetchLatest(channel, current, etag);
            ReleaseInfo chosen = fetched.notModified() ? previous : fetched.release();
            updated.put("etag", fetched.etag() != null ? fetched.etag() : etag);
            updated.put("release", chosen == null ? null : mapper.convertValue(chosen, OBJECT));
            updated.put("last_error", null);
        } catch (IOException | RuntimeException error) {
            updated.put("etag", etag);
            updated.put("release", previous == null ? null : mapper.convertValue(previous, OBJECT));
            updated.put("last_error", "检查更新失败：" + error.getMessage());
        }
        try {
            writeJson(LocalFileEvidence.checked(root, ".state/state/upgrade-cache.json"), updated);
        } catch (IOException ignored) { /* Cache failure must not break status responses. */ }
        return status(root, settings, container);
    }

    public Map<String, Object> startUpgrade(
            Path root,
            Map<String, Object> settings,
            boolean container,
            int webPort,
            String requestedVersion,
            String requestedChannel,
            Runnable requestShutdown) {
        String channel = normalizeChannel(
                requestedChannel != null ? requestedChannel : (settings == null ? null : settings.get("upgrade_channel")));
        var effectiveSettings = new LinkedHashMap<String, Object>(settings == null ? Map.of() : settings);
        effectiveSettings.put("upgrade_channel", channel);
        String current = currentVersion();
        InstallEnvironment env = environment(container);
        if (!env.canSelfUpgrade()) {
            var res = new LinkedHashMap<String, Object>(status(root, effectiveSettings, container));
            res.put("started", false);
            res.put("message", "当前安装方式不支持自动升级，请使用命令行升级。");
            return res;
        }

        Path lockPath;
        try {
            lockPath = LocalFileEvidence.checked(root, ".state/state/upgrade.lock");
        } catch (IOException error) {
            throw new IllegalArgumentException("无法访问升级锁文件：" + error.getMessage(), error);
        }

        RootFileLock lock;
        try {
            lock = RootFileLock.acquire(lockPath, 0);
        } catch (RootFileLock.Busy busy) {
            throw new IllegalStateException("已有升级任务正在进行中，请稍候。");
        } catch (IOException error) {
            throw new IllegalArgumentException("无法获取升级锁：" + error.getMessage(), error);
        }

        boolean releaseShutdown = false;
        try {
            Map<String, Object> cache = readSafe(root, ".state/state/upgrade-cache.json");
            ReleaseInfo release = channel.equals(stringValue(cache.get("channel")))
                    ? decodeRelease(cache.get("release")) : null;
            if (release == null || (requestedVersion != null && !sameVersion(release.version(), requestedVersion))) {
                check(root, effectiveSettings, container, true);
                cache = readSafe(root, ".state/state/upgrade-cache.json");
                release = channel.equals(stringValue(cache.get("channel")))
                        ? decodeRelease(cache.get("release")) : null;
            }
            String targetRaw = requestedVersion != null && !requestedVersion.isBlank()
                    ? requestedVersion : (release != null ? release.version() : null);
            if (targetRaw == null) {
                throw new IllegalArgumentException("暂无可用的新版本信息，请先检查更新。");
            }
            SemanticVersion target = SemanticVersion.parse(targetRaw);
            SemanticVersion curr = SemanticVersion.parse(current);
            if (target.compareTo(curr) <= 0) {
                throw new IllegalArgumentException("当前版本 v" + current + " 已是最新（目标 v" + target.canonical() + "）。");
            }
            feed.verifyChannelAvailable(env.mode(), target.canonical(), release);

            if ("docker".equals(env.mode()) && env.helperConnected()) {
                Map<String, Object> helperRes = hostUpdater.startUpgrade(
                        Path.of(env.helperSocket()), target.canonical(), channel);
                var progress = new LinkedHashMap<String, Object>();
                progress.put("state", helperRes.getOrDefault("state", "starting"));
                progress.put("from_version", current);
                progress.put("target_version", target.canonical());
                progress.put("channel", channel);
                progress.put("started_at", Instant.now().toString());
                progress.put("message", helperRes.getOrDefault("message", "已通知宿主机升级助手开始升级"));
                progress.put("error", helperRes.get("error"));
                writeJson(LocalFileEvidence.checked(root, ".state/state/upgrade.json"), progress);
                appendLog(root, "Requested Docker host helper upgrade " + current + " -> " + target.canonical());
                var out = new LinkedHashMap<String, Object>(status(root, effectiveSettings, container));
                out.put("started", true);
                return out;
            }

            if ("pip".equals(env.mode())) {
                var progress = new LinkedHashMap<String, Object>();
                progress.put("state", "starting");
                progress.put("from_version", current);
                progress.put("target_version", target.canonical());
                progress.put("channel", channel);
                progress.put("started_at", Instant.now().toString());
                progress.put("message", "正在启动独立升级进程并准备停止当前服务…");
                progress.put("error", null);
                progress.put("rollback_attempted", false);
                Path progressFile = LocalFileEvidence.checked(root, ".state/state/upgrade.json");
                Path logFile = LocalFileEvidence.checked(root, ".state/logs/upgrade.log");
                writeJson(progressFile, progress);
                appendLog(root, "Starting detached pip upgrade " + current + " -> " + target.canonical());
                lock.close();
                lock = null;
                long pid = ProcessHandle.current().pid();
                long helperPid = spawnDetachedPipRunner(
                        env.pythonExecutable(), root, pid, webPort, current, target.canonical(), channel, logFile);
                progress.put("helper_pid", helperPid);
                writeJson(progressFile, progress);
                hintCache = null;
                releaseShutdown = requestShutdown != null;
                if (releaseShutdown) requestShutdown.run();
                var out = new LinkedHashMap<String, Object>(status(root, effectiveSettings, container));
                out.put("started", true);
                out.put("restarting", releaseShutdown);
                return out;
            }

            throw new IllegalStateException("不支持的升级模式：" + env.mode());
        } catch (IOException error) {
            throw new IllegalArgumentException("无法启动升级：" + error.getMessage(), error);
        } finally {
            if (lock != null) {
                try { lock.close(); } catch (IOException ignored) {}
            }
        }
    }

    /** Periodic non-blocking hook called by ResidentService. */
    public void tick(
            Path root,
            Map<String, Object> settings,
            boolean container,
            int webPort,
            boolean idle,
            Runnable requestShutdown) {
        long now = System.nanoTime();
        if (settings == null || !Boolean.TRUE.equals(settings.get("auto_upgrade"))) return;
        if (lastTickNanos != 0 && now - lastTickNanos < TICK_MIN_INTERVAL_NANOS) return;
        lastTickNanos = now;
        if (!checking.compareAndSet(false, true)) return;
        jobs.submit(() -> {
            try {
                Map<String, Object> result = check(root, settings, container, false);
                boolean autoUpgrade = settings != null && Boolean.TRUE.equals(settings.get("auto_upgrade"));
                if (autoUpgrade
                        && idle
                        && Boolean.TRUE.equals(result.get("update_available"))
                        && Boolean.TRUE.equals(result.get("can_self_upgrade"))) {
                    Map<?, ?> prog = result.get("progress") instanceof Map<?, ?> m ? m : null;
                    String state = prog == null ? null : stringValue(prog.get("state"));
                    if (state == null || !ACTIVE_STATES.contains(state)) {
                        startUpgrade(root, settings, container, webPort, null, null, requestShutdown);
                    }
                }
            } catch (RuntimeException ignored) {
                /* Background update checks must never disturb transfers or seeding. */
            } finally {
                checking.set(false);
            }
            return Map.of();
        });
    }

    @SdkOperation("upgrade.status")
    public Map<String, Object> sdkStatus(Map<String, Object> args) {
        Path root = Path.of((String) args.get("root"));
        @SuppressWarnings("unchecked")
        Map<String, Object> settings = args.get("settings") instanceof Map<?, ?> m
                ? (Map<String, Object>) m : Map.of();
        return status(root, settings, "1".equals(System.getenv("FQDB_CONTAINER")));
    }

    @SdkOperation("upgrade.check")
    public Map<String, Object> sdkCheck(Map<String, Object> args) {
        Path root = Path.of((String) args.get("root"));
        @SuppressWarnings("unchecked")
        Map<String, Object> settings = args.get("settings") instanceof Map<?, ?> m
                ? (Map<String, Object>) m : Map.of();
        boolean force = !Boolean.FALSE.equals(args.get("force"));
        return check(root, settings, "1".equals(System.getenv("FQDB_CONTAINER")), force);
    }

    @SdkOperation("upgrade.start")
    public Map<String, Object> sdkStart(Map<String, Object> args) {
        Path root = Path.of((String) args.get("root"));
        @SuppressWarnings("unchecked")
        Map<String, Object> settings = args.get("settings") instanceof Map<?, ?> m
                ? (Map<String, Object>) m : Map.of();
        int port = args.get("port") instanceof Number n ? n.intValue() : 0;
        return startUpgrade(
                root,
                settings,
                "1".equals(System.getenv("FQDB_CONTAINER")),
                port,
                stringValue(args.get("version")),
                stringValue(args.get("channel")),
                null);
    }

    private long spawnDetachedPipRunner(
            String python,
            Path root,
            long pid,
            int port,
            String fromVersion,
            String targetVersion,
            String channel,
            Path logFile) throws IOException {
        boolean windows = System.getProperty("os.name").toLowerCase(Locale.ROOT).startsWith("windows");
        String launcher = "import os, subprocess, sys; "
                + "f = open(sys.argv[1], 'ab'); "
                + "kw = {'stdin': subprocess.DEVNULL, 'stdout': f, 'stderr': f, 'close_fds': True}; "
                + (windows
                        ? "kw['creationflags'] = getattr(subprocess, 'CREATE_NEW_PROCESS_GROUP', 0) | getattr(subprocess, 'DETACHED_PROCESS', 0); "
                        : "kw['start_new_session'] = True; ")
                + "p = subprocess.Popen(sys.argv[2:], **kw); "
                + "print(p.pid, flush=True)";
        List<String> command = List.of(
                python, "-c", launcher,
                logFile.toString(),
                python, "-m", "fqdb.upgrade.runner",
                "--root", root.toString(),
                "--pid", Long.toString(pid),
                "--port", Integer.toString(port),
                "--from-version", fromVersion,
                "--target-version", targetVersion,
                "--channel", channel);
        var builder = new ProcessBuilder(command);
        builder.redirectErrorStream(true);
        Process wrapper = builder.start();
        String output;
        try (var in = wrapper.getInputStream()) {
            output = new String(in.readNBytes(4096), StandardCharsets.UTF_8).strip();
        }
        try {
            wrapper.waitFor(5, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        String lastLine = output.lines().reduce((first, second) -> second).orElse("");
        try {
            return Long.parseLong(lastLine.strip());
        } catch (NumberFormatException ignored) {
            return wrapper.pid();
        }
    }

    private Map<String, Object> readProgress(Path root, InstallEnvironment env) {
        if ("docker".equals(env.mode()) && env.helperConnected()) {
            try {
                return hostUpdater.status(Path.of(env.helperSocket()));
            } catch (IOException ignored) { /* Fall back to last persisted upgrade.json. */ }
        }
        Map<String, Object> progress = readSafe(root, ".state/state/upgrade.json");
        return progress.isEmpty() ? null : progress;
    }

    private ReleaseInfo decodeRelease(Object raw) {
        if (raw == null) return null;
        try {
            return mapper.convertValue(raw, ReleaseInfo.class);
        } catch (IllegalArgumentException ignored) {
            return null;
        }
    }

    private static boolean isUpdateAvailable(String current, ReleaseInfo release) {
        if (release == null || release.version() == null) return false;
        try {
            return SemanticVersion.parse(release.version()).compareTo(SemanticVersion.parse(current)) > 0;
        } catch (IllegalArgumentException ignored) {
            return false;
        }
    }

    private static boolean sameVersion(String a, String b) {
        try {
            return SemanticVersion.parse(a).equals(SemanticVersion.parse(b));
        } catch (IllegalArgumentException ignored) {
            return a.equals(b);
        }
    }

    public static String normalizeChannel(Object raw) {
        if (raw instanceof String s && "beta".equalsIgnoreCase(s.strip())) return "beta";
        return "stable";
    }

    private Map<String, Object> readSafe(Path root, String relative) {
        try {
            Path file = LocalFileEvidence.checked(root, relative);
            if (!Files.isRegularFile(file)) return Map.of();
            return readJson(file);
        } catch (IOException | RuntimeException ignored) {
            return Map.of();
        }
    }

    private Map<String, Object> readJson(Path file) throws IOException {
        Map<String, Object> value = mapper.readValue(Files.readAllBytes(file), OBJECT);
        return value == null ? new LinkedHashMap<>() : new LinkedHashMap<>(value);
    }

    private void writeJson(Path file, Map<String, Object> value) throws IOException {
        Files.createDirectories(file.getParent());
        FileOperations.writeAtomic(file, mapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(value), false);
        hintCache = null;
    }

    private void appendLog(Path root, String line) {
        try {
            Path file = LocalFileEvidence.checked(root, ".state/logs/upgrade.log");
            Files.createDirectories(file.getParent());
            String entry = Instant.now() + " [java] " + line + System.lineSeparator();
            Files.writeString(
                    file, entry, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException ignored) {}
    }

    private String readLogTail(Path root) {
        try (FileChannel channel = FileChannel.open(LocalFileEvidence.checked(root, ".state/logs/upgrade.log"))) {
            channel.position(Math.max(0, channel.size() - LOG_TAIL_BYTES));
            var buffer = java.nio.ByteBuffer.allocate(LOG_TAIL_BYTES);
            while (buffer.hasRemaining() && channel.read(buffer) > 0) {}
            return StandardCharsets.UTF_8.decode(buffer.flip()).toString();
        } catch (NoSuchFileException absent) {
            return "";
        } catch (IOException ignored) {
            return "";
        }
    }

    private static Path currentJarPath() {
        String prop = System.getProperty("fqdb.service.jar");
        if (prop != null && !prop.isBlank()) return Path.of(prop.strip());
        try {
            var source = UpgradeService.class.getProtectionDomain().getCodeSource();
            if (source != null && source.getLocation() != null) {
                return Path.of(source.getLocation().toURI());
            }
        } catch (Exception ignored) {}
        return null;
    }

    private static Instant parseInstant(String raw) {
        if (raw == null || raw.isBlank()) return null;
        try { return Instant.parse(raw); }
        catch (RuntimeException ignored) { return null; }
    }

    private static String stringValue(Object raw) {
        return raw instanceof String s && !s.isBlank() ? s : null;
    }
}
