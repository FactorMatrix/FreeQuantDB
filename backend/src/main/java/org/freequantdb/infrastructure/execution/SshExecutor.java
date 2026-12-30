package org.freequantdb.infrastructure.execution;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Executes a whole batch business operation over one SSH session by invoking the remote FQDB JAR
 * in lightweight {@code worker} mode (NDJSON request -> progress/event lines -> result/error line).
 * Never silently falls back to SMB reads on error.
 */
public final class SshExecutor {
    private static final TypeReference<Map<String, Object>> OBJECT = new TypeReference<>() {};
    private static final int MAX_STDERR_BYTES = 16_384;
    private static final ScheduledExecutorService TIMEOUT_WATCHDOG =
            Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "fqdb-ssh-watchdog");
                thread.setDaemon(true);
                return thread;
            });

    static ScheduledFuture<?> armTimeout(Process process, Duration timeout, AtomicBoolean timedOut) {
        long ms = Math.max(1_000L, (timeout == null ? Duration.ofMinutes(30) : timeout).toMillis());
        return TIMEOUT_WATCHDOG.schedule(() -> {
            timedOut.set(true);
            process.destroyForcibly();
        }, ms, TimeUnit.MILLISECONDS);
    }

    private final ExecutionConfig config;
    private final ObjectMapper mapper;
    private final String expectedVersion;
    private final ExecutionRouter router;

    public SshExecutor(ExecutionConfig config, ObjectMapper mapper, String expectedVersion) {
        this(config, mapper, expectedVersion, new ExecutionRouter(mapper));
    }

    public SshExecutor(ExecutionConfig config, ObjectMapper mapper, String expectedVersion, ExecutionRouter router) {
        this.config = config;
        this.mapper = mapper;
        this.expectedVersion = expectedVersion;
        this.router = router == null ? new ExecutionRouter(mapper) : router;
    }

    public String mode() {
        return ExecutionConfig.MODE_SSH;
    }

    public Map<String, Object> execute(
            String operation,
            Map<String, Object> payload,
            Duration timeout,
            Consumer<Map<String, Object>> onProgress) {
        config.requireSshConfigured(true);
        ensureLocalSshDir();
        String remoteCmd = ExecutionConfig.shellQuote(config.effectiveJava())
                + " -XX:+ExitOnOutOfMemoryError -jar "
                + ExecutionConfig.shellQuote(config.workerPath())
                + " worker run";
        var builder = new ProcessBuilder(config.buildSshCommand(remoteCmd));
        var stderrText = new AtomicReference<>("");
        Process process;
        try {
            process = builder.start();
        } catch (IOException error) {
            throw new RemoteExecutionException("ssh_spawn_failed", "无法启动 SSH 客户端：" + error.getMessage(), error);
        }
        Thread stderrReader = startStderrReader(process.getErrorStream(), stderrText);
        Duration effectiveTimeout = timeout == null ? Duration.ofMinutes(30) : timeout;
        var timedOut = new AtomicBoolean(false);
        ScheduledFuture<?> watchdog = armTimeout(process, effectiveTimeout, timedOut);
        long deadlineNanos = System.nanoTime() + Math.max(1_000_000_000L, effectiveTimeout.toNanos());
        try {
            var request = new LinkedHashMap<String, Object>();
            request.put("operation", operation);
            request.put("root", config.remoteRoot());
            request.put("io_concurrency", config.ioConcurrency());
            request.put("expected_version", expectedVersion);
            request.put("payload", payload == null ? Map.of() : payload);
            try (OutputStream out = process.getOutputStream()) {
                out.write(mapper.writeValueAsBytes(request));
                out.write('\n');
                out.flush();
            }

            Map<String, Object> finalResult = null;
            try (var reader = new BufferedReader(
                    new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (Thread.currentThread().isInterrupted()) {
                        process.destroyForcibly();
                        throw new RemoteExecutionException("cancelled", "远程任务已取消。");
                    }
                    if (System.nanoTime() > deadlineNanos) {
                        process.destroyForcibly();
                        throw new RemoteExecutionException("timeout", "远程执行超时（" + config.locationLabel() + "）。");
                    }
                    String trimmed = line.strip();
                    if (trimmed.isEmpty() || !trimmed.startsWith("{")) continue;
                    Map<String, Object> frame;
                    try {
                        frame = mapper.readValue(trimmed, OBJECT);
                    } catch (IOException malformed) {
                        throw new RemoteExecutionException("protocol_error", "远程 Worker 返回了无效 JSON。", malformed);
                    }
                    String type = String.valueOf(frame.get("type"));
                    if ("progress".equals(type)) {
                        if (onProgress != null && frame.get("data") instanceof Map<?, ?> raw) {
                            @SuppressWarnings("unchecked")
                            Map<String, Object> progress = (Map<String, Object>) raw;
                            onProgress.accept(progress);
                        }
                    } else if ("result".equals(type)) {
                        @SuppressWarnings("unchecked")
                        Map<String, Object> data = frame.get("data") instanceof Map<?, ?> raw
                                ? (Map<String, Object>) raw : Map.of();
                        finalResult = data;
                        break;
                    } else if ("error".equals(type)) {
                        String code = frame.get("code") instanceof String c ? c : "remote_error";
                        String message = frame.get("message") instanceof String m ? m : "远程执行失败";
                        throw new RemoteExecutionException(code, message);
                    }
                }
            }
            long waitMs = Math.max(1000L, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()));
            boolean exited = process.waitFor(waitMs, TimeUnit.MILLISECONDS);
            if (!exited) {
                process.destroyForcibly();
                throw new RemoteExecutionException("timeout", "远程 Worker 未在规定时间内退出。");
            }
            stderrReader.join(1000);
            if (finalResult != null) return finalResult;
            if (timedOut.get()) {
                throw new RemoteExecutionException("timeout", "远程执行超时（" + config.locationLabel() + "）。");
            }
            int code = process.exitValue();
            String err = stderrText.get().strip();
            throw new RemoteExecutionException(
                    "remote_exit",
                    "远程执行失败（exit=" + code + "）" + (err.isEmpty() ? "" : "：" + err));
        } catch (InterruptedException interrupted) {
            process.destroyForcibly();
            Thread.currentThread().interrupt();
            throw new RemoteExecutionException("cancelled", "远程任务已取消。", interrupted);
        } catch (RemoteExecutionException remote) {
            process.destroyForcibly();
            throw remote;
        } catch (IOException error) {
            process.destroyForcibly();
            if (timedOut.get()) {
                throw new RemoteExecutionException("timeout", "远程执行超时（" + config.locationLabel() + "）。", error);
            }
            throw new RemoteExecutionException("ssh_io_error", "SSH 通信异常：" + error.getMessage(), error);
        } finally {
            watchdog.cancel(false);
            if (process.isAlive()) process.destroyForcibly();
        }
    }

    /** Probe SSH connectivity, remote root path, root-id match, OS/arch, Java runtime, and Worker health. */
    public Map<String, Object> probe(String localRootId) {
        config.requireSshConfigured(false);
        var report = new LinkedHashMap<String, Object>();
        String localPlatform = ExecutionRouter.localPlatform();
        report.put("location", config.locationLabel());
        report.put("remote_root", config.remoteRoot());
        report.put("worker_path", config.workerPath());
        report.put("expected_version", expectedVersion);
        report.put("local_platform", localPlatform);

        String qRoot = ExecutionConfig.shellQuote(config.remoteRoot());
        String qJava = ExecutionConfig.shellQuote(config.effectiveJava());
        String qWorker = config.workerPath().isEmpty() ? "''" : ExecutionConfig.shellQuote(config.workerPath());
        String checkScript =
                "printf 'SSH_OK\\n'; "
                + "if [ -d " + qRoot + " ]; then printf 'ROOT_DIR=OK\\n'; else printf 'ROOT_DIR=MISSING\\n'; fi; "
                + "if [ -f " + qRoot + "/.state/root-id.json ]; then printf 'ROOT_ID='; cat " + qRoot + "/.state/root-id.json; printf '\\n'; else printf 'ROOT_ID=MISSING\\n'; fi; "
                + "if command -v " + qJava + " >/dev/null 2>&1 || [ -x " + qJava + " ]; then printf 'JAVA_VER='; " + qJava + " -version 2>&1 | head -n 1; else printf 'JAVA_VER=MISSING\\n'; fi; "
                + "if [ -n " + qWorker + " ] && [ -f " + qWorker + " ]; then printf 'WORKER_JAR=OK\\n'; else printf 'WORKER_JAR=MISSING\\n'; fi; "
                + "printf 'UNAME='; uname -sm";
        String output = runSimpleShell(checkScript, Duration.ofSeconds(20));
        boolean rootDirOk = false;
        String remoteRootId = null;
        String javaVersion = null;
        boolean workerJarOk = false;
        String osArch = "";
        for (String raw : output.split("\\R")) {
            String line = raw.strip();
            if (line.equals("ROOT_DIR=OK")) rootDirOk = true;
            else if (line.startsWith("ROOT_ID=")) {
                String v = line.substring(8).strip();
                if (!"MISSING".equals(v)) remoteRootId = v.replaceAll("^\"|\"$", "");
            } else if (line.startsWith("JAVA_VER=")) {
                String v = line.substring(9).strip();
                if (!"MISSING".equals(v)) javaVersion = v;
            } else if (line.equals("WORKER_JAR=OK")) workerJarOk = true;
            else if (line.startsWith("UNAME=")) osArch = line.substring(6).strip();
        }
        String remotePlatform = parseUnamePlatform(osArch);
        Path installCandidate = router.resolveWorkerJar(ExecutionRouter.currentJarPath(), remotePlatform);

        report.put("ssh_ok", true);
        report.put("remote_root_exists", rootDirOk);
        report.put("java_version", javaVersion);
        report.put("worker_jar_exists", workerJarOk);
        report.put("remote_os", osArch);
        report.put("remote_platform", remotePlatform);
        report.put("arch_compatible",
                localPlatform.equals(remotePlatform)
                        || installCandidate != null
                        || ExecutionRouter.isPublishedWorkerPlatform(remotePlatform));
        report.put("can_push_worker_jar", installCandidate != null);
        if (installCandidate != null) {
            report.put("resolved_worker_jar", installCandidate.getFileName().toString());
        }
        report.put("local_root_id", localRootId);
        report.put("remote_root_id", remoteRootId);
        boolean rootIdMatches = localRootId != null && !localRootId.isEmpty() && localRootId.equals(remoteRootId);
        report.put("root_id_matches", rootIdMatches);

        if (workerJarOk && javaVersion != null && rootDirOk) {
            try {
                Map<String, Object> workerProbe = execute(
                        "probe",
                        Map.of("expected_root_id", localRootId == null ? "" : localRootId),
                        Duration.ofSeconds(20),
                        null);
                report.put("worker_probe", workerProbe);
                String workerVer = workerProbe.get("worker_version") instanceof String s ? s : null;
                boolean codecsOk = !Boolean.FALSE.equals(workerProbe.get("codecs_ok"));
                report.put("worker_version", workerVer);
                report.put("version_matches", expectedVersion != null && expectedVersion.equals(workerVer));
                report.put("codecs_ok", codecsOk);
                if (!codecsOk && workerProbe.get("codecs_error") instanceof String ce) {
                    report.put("worker_error", "远程 Worker 架构与当前主机不匹配（压缩编解码库不可用）：" + ce);
                }
                report.put("ready", rootIdMatches && codecsOk && expectedVersion != null && expectedVersion.equals(workerVer));
            } catch (RemoteExecutionException error) {
                report.put("worker_error", error.getMessage());
                report.put("worker_version", null);
                report.put("version_matches", false);
                report.put("codecs_ok", false);
                report.put("ready", false);
            }
        } else {
            report.put("worker_version", null);
            report.put("version_matches", false);
            report.put("codecs_ok", false);
            report.put("ready", false);
        }
        return report;
    }

    /**
     * Detect remote OS/arch, resolve (or auto-download & SHA-256 verify) a platform-compatible
     * Worker JAR (refusing to push a mismatched single-arch JAR), atomically upload with SHA-256
     * verification, and probe it.
     */
    public Map<String, Object> installWorker(Path explicitOrCurrentJar) throws IOException {
        return installWorker(explicitOrCurrentJar, null);
    }

    public Map<String, Object> installWorker(Path explicitOrCurrentJar, Path cacheDir) throws IOException {
        config.requireSshConfigured(true);
        String uname = runSimpleShell("uname -sm", Duration.ofSeconds(15)).strip();
        String remotePlatform = parseUnamePlatform(uname);
        Path jarToUpload = router.resolveWorkerJar(explicitOrCurrentJar, remotePlatform, cacheDir);
        if (jarToUpload == null) {
            String downloadError = null;
            if (ExecutionRouter.isPublishedWorkerPlatform(remotePlatform)) {
                try {
                    jarToUpload = router.downloadWorkerJar(remotePlatform, cacheDir);
                } catch (RemoteExecutionException | IOException error) {
                    downloadError = error.getMessage();
                }
            }
            if (jarToUpload == null) {
                String localPlatform = ExecutionRouter.localPlatform();
                String suffix = downloadError != null ? "（自动下载失败：" + downloadError + "）" : "";
                throw new RemoteExecutionException(
                        "arch_mismatch",
                        "无法自动推送不匹配的 Worker JAR：本地架构为 " + localPlatform
                                + "，远程架构为 " + remotePlatform + suffix
                                + "。也可将匹配 " + remotePlatform + " 的 fqdb-core-" + expectedVersion + "-" + remotePlatform
                                + ".jar（或通用全架构 JAR）放入 FQDB_WORKER_JAR_DIR / 程序目录，或直接放置到远程 " + config.workerPath() + "。");
            }
        }
        if (!Files.isRegularFile(jarToUpload)) {
            throw new RemoteExecutionException("local_jar_missing", "找不到本地 Worker JAR：" + jarToUpload);
        }
        String localHash = sha256Hex(jarToUpload);
        long size = Files.size(jarToUpload);
        String target = config.workerPath();
        String dir = target.contains("/") ? target.substring(0, target.lastIndexOf('/')) : ".";
        if (dir.isEmpty()) dir = "/";
        String tmp = target + ".upload-" + ProcessHandle.current().pid() + "-" + System.nanoTime();
        String qDir = ExecutionConfig.shellQuote(dir);
        String qTmp = ExecutionConfig.shellQuote(tmp);
        String qTarget = ExecutionConfig.shellQuote(target);
        String remoteCmd = "set -eu; mkdir -p " + qDir + "; cat > " + qTmp
                + "; HASH=$(sha256sum " + qTmp + " | awk '{print $1}')"
                + "; if [ \"$HASH\" != " + ExecutionConfig.shellQuote(localHash) + " ]; then rm -f " + qTmp + "; echo 'SHA256 mismatch' >&2; exit 2; fi"
                + "; chmod 0644 " + qTmp + "; mv -f " + qTmp + " " + qTarget + "; echo \"$HASH\"";
        ensureLocalSshDir();
        var builder = new ProcessBuilder(config.buildSshCommand(remoteCmd));
        var stderrText = new AtomicReference<>("");
        Process process = builder.start();
        Thread stderrReader = startStderrReader(process.getErrorStream(), stderrText);
        var timedOut = new AtomicBoolean(false);
        ScheduledFuture<?> watchdog = armTimeout(process, Duration.ofMinutes(5), timedOut);
        try {
            try (InputStream in = Files.newInputStream(jarToUpload); OutputStream out = process.getOutputStream()) {
                in.transferTo(out);
                out.flush();
            }
            String stdout = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8).strip();
            boolean finished = process.waitFor(5, TimeUnit.MINUTES);
            stderrReader.join(1000);
            if (timedOut.get() || !finished) {
                process.destroyForcibly();
                throw new RemoteExecutionException("timeout", "上传 Worker JAR 超时。");
            }
            if (process.exitValue() != 0) {
                throw new RemoteExecutionException("upload_failed", "安装 Worker 失败：" + stderrText.get().strip());
            }
            var result = new LinkedHashMap<String, Object>();
            result.put("status", "installed");
            result.put("worker_path", target);
            result.put("source_jar", jarToUpload.getFileName().toString());
            result.put("remote_platform", remotePlatform);
            result.put("sha256", stdout.isEmpty() ? localHash : stdout);
            result.put("size_bytes", size);
            result.put("version", expectedVersion == null ? "" : expectedVersion);
            return result;
        } catch (IOException error) {
            if (timedOut.get()) {
                throw new RemoteExecutionException("timeout", "上传 Worker JAR 超时。", error);
            }
            throw error;
        } catch (InterruptedException interrupted) {
            process.destroyForcibly();
            Thread.currentThread().interrupt();
            throw new RemoteExecutionException("cancelled", "安装 Worker 已取消。", interrupted);
        } finally {
            watchdog.cancel(false);
            if (process.isAlive()) process.destroyForcibly();
        }
    }

    static String parseUnamePlatform(String unameOutput) {
        if (unameOutput == null || unameOutput.isBlank()) return "unknown-unknown";
        String[] parts = unameOutput.strip().split("\\s+");
        if (parts.length >= 2) {
            return ExecutionRouter.normalizePlatform(parts[0], parts[1]);
        }
        return ExecutionRouter.normalizePlatform(parts[0], "");
    }

    private String runSimpleShell(String script, Duration timeout) {
        ensureLocalSshDir();
        var builder = new ProcessBuilder(config.buildSshCommand(script));
        var stderrText = new AtomicReference<>("");
        Process process;
        try {
            process = builder.start();
        } catch (IOException error) {
            throw new RemoteExecutionException("ssh_spawn_failed", "无法启动 SSH 客户端：" + error.getMessage(), error);
        }
        Thread stderrReader = startStderrReader(process.getErrorStream(), stderrText);
        var timedOut = new AtomicBoolean(false);
        ScheduledFuture<?> watchdog = armTimeout(process, timeout, timedOut);
        try {
            process.getOutputStream().close();
            String stdout = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            boolean exited = process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS);
            stderrReader.join(1000);
            if (timedOut.get() || !exited) {
                process.destroyForcibly();
                throw new RemoteExecutionException("timeout", "SSH 连接超时（" + config.locationLabel() + "）。");
            }
            if (process.exitValue() != 0) {
                String err = stderrText.get().strip();
                throw new RemoteExecutionException("ssh_failed",
                        "SSH 连接失败（exit=" + process.exitValue() + "）" + (err.isEmpty() ? "" : "：" + err));
            }
            return stdout;
        } catch (InterruptedException interrupted) {
            process.destroyForcibly();
            Thread.currentThread().interrupt();
            throw new RemoteExecutionException("cancelled", "SSH 检测已取消。", interrupted);
        } catch (IOException error) {
            process.destroyForcibly();
            if (timedOut.get()) {
                throw new RemoteExecutionException("timeout", "SSH 连接超时（" + config.locationLabel() + "）。", error);
            }
            throw new RemoteExecutionException("ssh_io_error", "SSH 检测异常：" + error.getMessage(), error);
        } finally {
            watchdog.cancel(false);
            if (process.isAlive()) process.destroyForcibly();
        }
    }

    private static void ensureLocalSshDir() {
        String home = System.getenv("HOME");
        if (home == null || home.isBlank()) home = System.getProperty("user.home");
        if (home == null || home.isBlank()) return;
        try {
            Path sshDir = Path.of(home, ".ssh");
            if (!Files.exists(sshDir)) {
                Files.createDirectories(sshDir);
            }
        } catch (IOException ignored) {
            // Read-only or non-standard home: let OpenSSH report if needed.
        }
    }

    private static Thread startStderrReader(InputStream err, AtomicReference<String> target) {
        var thread = new Thread(() -> {
            try {
                byte[] bytes = err.readNBytes(MAX_STDERR_BYTES);
                target.set(new String(bytes, StandardCharsets.UTF_8));
            } catch (IOException ignored) {}
        }, "fqdb-ssh-stderr");
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private static String sha256Hex(Path file) throws IOException {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            try (InputStream in = Files.newInputStream(file)) {
                byte[] buf = new byte[65536];
                for (int n; (n = in.read(buf)) != -1;) md.update(buf, 0, n);
            }
            return HexFormat.of().formatHex(md.digest());
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
