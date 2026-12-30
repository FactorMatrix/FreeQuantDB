package org.freequantdb.infrastructure.execution;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Immutable validated snapshot of data-local execution settings stored in root config. */
public record ExecutionConfig(
        String mode,
        String sshHost,
        int sshPort,
        String sshUser,
        String sshKeyPath,
        boolean sshUseAgent,
        String remoteRoot,
        String workerPath,
        String workerJavaPath,
        int ioConcurrency) {

    public static final String MODE_LOCAL = "local";
    public static final String MODE_SSH = "ssh";
    public static final int DEFAULT_SSH_PORT = 22;
    public static final int DEFAULT_IO_CONCURRENCY = 1;
    public static final int MAX_IO_CONCURRENCY = 8;

    public static ExecutionConfig local() {
        return new ExecutionConfig(MODE_LOCAL, "", DEFAULT_SSH_PORT, "", "", true, "", "", "", DEFAULT_IO_CONCURRENCY);
    }

    public static ExecutionConfig fromSettings(Map<String, Object> settings) {
        if (settings == null || settings.isEmpty()) return local();
        String rawMode = str(settings.get("execution_mode"));
        String mode;
        if (rawMode.isEmpty() || MODE_LOCAL.equals(rawMode)) mode = MODE_LOCAL;
        else if (MODE_SSH.equals(rawMode)) mode = MODE_SSH;
        else throw new RemoteExecutionException("config_invalid", "不支持的执行模式：" + rawMode + "（仅支持 local 或 ssh）。");
        String host = str(settings.get("ssh_host"));
        int port = intVal(settings.get("ssh_port"), DEFAULT_SSH_PORT, 1, 65535);
        String user = str(settings.get("ssh_user"));
        String keyPath = str(settings.get("ssh_key_path"));
        boolean useAgent = !Boolean.FALSE.equals(settings.get("ssh_use_agent"));
        String remoteRoot = str(settings.get("remote_root"));
        String workerPath = str(settings.get("worker_path"));
        String javaPath = str(settings.get("worker_java_path"));
        int concurrency = intVal(settings.get("io_concurrency"), DEFAULT_IO_CONCURRENCY, 1, MAX_IO_CONCURRENCY);
        return new ExecutionConfig(mode, host, port, user, keyPath, useAgent, remoteRoot, workerPath, javaPath, concurrency);
    }

    public boolean isSsh() {
        return MODE_SSH.equals(mode);
    }

    public String locationLabel() {
        if (!isSsh()) return MODE_LOCAL;
        String target = sshUser.isEmpty() ? sshHost : sshUser + "@" + sshHost;
        return sshPort == DEFAULT_SSH_PORT ? "ssh:" + target : "ssh:" + target + ":" + sshPort;
    }

    public String effectiveJava() {
        return workerJavaPath.isEmpty() ? "java" : workerJavaPath;
    }

    public void requireSshConfigured(boolean requireWorker) {
        if (sshHost.isEmpty()) throw new RemoteExecutionException("config_missing", "未配置 SSH 远程主机（ssh_host）。");
        if (sshHost.startsWith("-") || hasControlOrWhitespace(sshHost))
            throw new RemoteExecutionException("config_invalid", "SSH 主机地址格式无效。");
        if (!sshUser.isEmpty() && (sshUser.startsWith("-") || hasControlOrWhitespace(sshUser)))
            throw new RemoteExecutionException("config_invalid", "SSH 用户名格式无效。");
        if (sshPort < 1 || sshPort > 65535)
            throw new RemoteExecutionException("config_invalid", "SSH 端口必须在 1..65535 之间。");
        if (remoteRoot.isEmpty())
            throw new RemoteExecutionException("config_missing", "未配置远程数据根目录（remote_root）。");
        if (!remoteRoot.startsWith("/") && !remoteRoot.matches("^[A-Za-z]:[\\\\/].*"))
            throw new RemoteExecutionException("config_invalid", "远程数据根目录必须为绝对路径。");
        if (hasControl(remoteRoot))
            throw new RemoteExecutionException("config_invalid", "远程数据根目录包含非法字符。");
        if (requireWorker && workerPath.isEmpty())
            throw new RemoteExecutionException("config_missing", "未配置远程 Worker JAR 路径（worker_path）。");
        if (!workerPath.isEmpty() && hasControl(workerPath))
            throw new RemoteExecutionException("config_invalid", "远程 Worker 路径包含非法字符。");
        if (!workerJavaPath.isEmpty() && hasControl(workerJavaPath))
            throw new RemoteExecutionException("config_invalid", "远程 Java 路径包含非法字符。");
        if (!sshKeyPath.isEmpty() && hasControl(sshKeyPath))
            throw new RemoteExecutionException("config_invalid", "SSH 私钥路径包含非法字符。");
    }

    /** Build a non-interactive OpenSSH argv invoking a single remote shell command. */
    public List<String> buildSshCommand(String remoteCommand) {
        requireSshConfigured(false);
        var cmd = new ArrayList<String>();
        cmd.add("ssh");
        cmd.add("-T");
        cmd.add("-o"); cmd.add("BatchMode=yes");
        cmd.add("-o"); cmd.add("StrictHostKeyChecking=accept-new");
        cmd.add("-o"); cmd.add("ConnectTimeout=10");
        cmd.add("-o"); cmd.add("ServerAliveInterval=15");
        cmd.add("-o"); cmd.add("ServerAliveCountMax=3");
        if (!sshUseAgent) {
            cmd.add("-o"); cmd.add("IdentityAgent=none");
        }
        if (sshPort != DEFAULT_SSH_PORT) {
            cmd.add("-p"); cmd.add(Integer.toString(sshPort));
        }
        if (!sshKeyPath.isEmpty()) {
            cmd.add("-i"); cmd.add(sshKeyPath);
            cmd.add("-o"); cmd.add("IdentitiesOnly=yes");
        }
        cmd.add(sshUser.isEmpty() ? sshHost : sshUser + "@" + sshHost);
        cmd.add(remoteCommand);
        return cmd;
    }

    public Map<String, Object> toPublicMap() {
        var out = new LinkedHashMap<String, Object>();
        out.put("execution_mode", mode);
        out.put("ssh_host", sshHost);
        out.put("ssh_port", sshPort);
        out.put("ssh_user", sshUser);
        out.put("ssh_key_path", sshKeyPath);
        out.put("ssh_use_agent", sshUseAgent);
        out.put("remote_root", remoteRoot);
        out.put("worker_path", workerPath);
        out.put("worker_java_path", workerJavaPath);
        out.put("io_concurrency", ioConcurrency);
        out.put("location", locationLabel());
        return out;
    }

    public static String shellQuote(String value) {
        return "'" + value.replace("'", "'\"'\"'") + "'";
    }

    private static String str(Object raw) {
        return raw instanceof String s ? s.strip() : "";
    }

    private static int intVal(Object raw, int fallback, int min, int max) {
        if (!(raw instanceof Number n)) return fallback;
        int v = n.intValue();
        return v < min || v > max ? fallback : v;
    }

    private static boolean hasControl(String s) {
        return s.codePoints().anyMatch(Character::isISOControl);
    }

    private static boolean hasControlOrWhitespace(String s) {
        return s.codePoints().anyMatch(cp -> Character.isISOControl(cp) || Character.isWhitespace(cp));
    }
}
