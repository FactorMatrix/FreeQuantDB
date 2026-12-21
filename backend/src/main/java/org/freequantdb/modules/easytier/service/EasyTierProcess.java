package org.freequantdb.modules.easytier.service;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.common.SdkOperation;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.jna.Library;
import com.sun.jna.Native;
import com.sun.jna.Pointer;
import com.sun.jna.Memory;
import com.sun.jna.win32.StdCallLibrary;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;

/** Own only the private no-TUN runtime. The privileged Linux namespace has its own supervisor. */
@Service
public class EasyTierProcess {
    static final String BUILD = "2.7.1-0d9c52b1-20261115";
    private static final int MAX_RPC_BYTES = 16 * 1024 * 1024;
    private static final boolean WINDOWS = System.getProperty("os.name").toLowerCase(Locale.ROOT).startsWith("windows");
    private static final boolean LINUX = "Linux".equals(System.getProperty("os.name"));
    private static final Pattern IPV4_SUBNET = Pattern.compile("(?:[0-9]{1,3}\\.){3}[0-9]{1,3}/[0-9]{1,2}");
    private final ObjectMapper mapper;
    private final AsyncOperations jobs;
    private final ConcurrentHashMap<String, Child> children = new ConcurrentHashMap<>();
    private final ExecutorService commands = Executors.newFixedThreadPool(2);

    public EasyTierProcess(ObjectMapper mapper, AsyncOperations jobs) {
        this.mapper = mapper;
        this.jobs = jobs;
    }

    @SdkOperation("easytier.core_start")
    public Object coreStart(Map<String, Object> args) {
        try { return start(args); }
        catch (IOException error) { throw new IllegalArgumentException("EasyTier 本机运行组件执行失败。"); }
    }

    @SdkOperation("easytier.core_status")
    public Object coreStatus(Map<String, Object> args) {
        return status(args);
    }

    @SdkOperation("easytier.core_stop")
    public Object coreStop(Map<String, Object> args) {
        return nativeWork(() -> stop(args));
    }

    @SdkOperation("easytier.cli_json")
    public Object cliJson(Map<String, Object> args) {
        return nativeWork(() -> rpc(args));
    }

    @SdkOperation("easytier.find_linux_runtime")
    public Object findLinuxRuntime(Map<String, Object> args) {
        return nativeWork(EasyTierProcess::findRuntime);
    }

    @SdkOperation("easytier.isolated_core_start")
    public Object isolatedCoreStart(Map<String, Object> args) {
        try { return startIsolated(args); }
        catch (IOException error) { throw new IllegalArgumentException("EasyTier 本机运行组件执行失败。"); }
    }

    @FunctionalInterface
    private interface Command {
        Object run() throws IOException, InterruptedException, ExecutionException;
    }

    private java.util.concurrent.CompletableFuture<Map<String, Object>> nativeWork(Command command) {
        return jobs.submit(commands, () -> {
            try {
                var result = new LinkedHashMap<String, Object>();
                result.put("value", command.run());
                return result;
            } catch (IOException | ExecutionException error) {
                throw new IllegalArgumentException("EasyTier 本机运行组件执行失败。");
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new IllegalArgumentException("EasyTier 本机运行组件操作已中断。");
            }
        });
    }

    static Path path(Object value) {
        if (value instanceof String text && !text.isEmpty()) {
            Path path = Path.of(text);
            if (path.isAbsolute()) return path;
        }
        throw new IllegalArgumentException("Invalid EasyTier runtime path");
    }

    static int port(Object value) {
        if (value instanceof Integer number && number >= 1 && number <= 65535) return number;
        throw new IllegalArgumentException("Invalid EasyTier RPC port");
    }

    static String subnet(Object value) {
        if (!(value instanceof String text) || !IPV4_SUBNET.matcher(text).matches()) {
            throw new IllegalArgumentException("Invalid EasyTier network");
        }
        String[] parts = text.split("[./]");
        for (int part = 0; part < 4; part++) {
            if (Integer.parseInt(parts[part]) > 255) throw new IllegalArgumentException("Invalid EasyTier IPv4 network");
        }
        if (Integer.parseInt(parts[4]) > 32) throw new IllegalArgumentException("Invalid EasyTier network prefix");
        return text;
    }

    String start(Map<String, Object> args) throws IOException {
        Path program = path(args.get("binary"));
        Path config = path(args.get("config"));
        int rpc = port(args.get("rpc"));
        String subnet = subnet(args.get("subnet"));
        var argv = coreArguments(program, config, rpc, subnet);
        Pointer job = null;
        if (LINUX) {
            // setpriv and the process both exec in place. Check the actual parent after
            // installing the death signal, so the child also dies across a startup race.
            if (EasyTierPrivateFiles.Linux.INSTANCE.geteuid() == 0) {
                program = trustedTool(program);
                argv.set(0,program.toString());
            }
            requireUnprivileged(program);
            Path setpriv = onPath("setpriv");
            if (setpriv != null) {
                argv.addAll(0, List.of(setpriv.toString(), "--no-new-privs", "--pdeathsig", "KILL", "/bin/sh", "-c",
                        "test \"$PPID\" = \"$1\" || exit 1; shift; exec \"$@\"", "fqdb-easytier", Long.toString(ProcessHandle.current().pid())));
            } else {
                if (EasyTierPrivateFiles.Linux.INSTANCE.geteuid() == 0 || "".equals(args.get("interpreter"))) throw new IOException("EasyTier requires setpriv on Linux");
                Path interpreter = path(args.get("interpreter"));
                argv.addAll(0, List.of(interpreter.toString(), "-IS", "-c", LINUX_CHILD_DEATH,
                        Long.toString(ProcessHandle.current().pid())));
            }
        } else if (WINDOWS) {
            job = WindowsJob.create();
        } else {
            throw new IllegalArgumentException("EasyTier 组网管理需要 Linux 或 Windows。");
        }
        Path cwd = WINDOWS ? program.getParent() : config.getParent();
        return launch(builder(argv, cwd), job, 5).id();
    }

    Map<String, Object> startIsolated(Map<String, Object> args) throws IOException {
        if (!LINUX || !(args.get("namespace") instanceof String namespace) || !namespace.matches("fqdb-et-[0-9a-f]{16}")) {
            throw new IllegalArgumentException("Invalid EasyTier Linux network namespace");
        }
        Path ip = onPath("ip");
        Path setpriv = onPath("setpriv");
        if (ip == null || setpriv == null) throw new IOException("Missing Linux EasyTier utilities");
        Path program = path(args.get("binary"));
        Path config = path(args.get("config"));
        if (!program.equals(onPath("easytier-core"))) throw new IOException("Untrusted isolated EasyTier binary");
        requireUnprivileged(program);
        Path state = config.getParent();
        String subnet = subnet(args.get("subnet"));
        var argv = coreArguments(program, config, 15888, subnet);
        argv.addAll(0, List.of(ip.toString(), "netns", "exec", namespace, setpriv.toString(), "--no-new-privs", "--pdeathsig", "KILL",
                "/bin/sh", "-c", "test \"$PPID\" = \"$1\" || exit 1; shift; umask 077; exec \"$@\"",
                "fqdb-isolated-easytier", Long.toString(ProcessHandle.current().pid())));
        var command = builder(argv, state);
        command.environment().clear();
        command.environment().put("PATH", SYSTEM_PATH);
        command.environment().put("HOME", state.toString());
        command.environment().put("XDG_CONFIG_HOME", state.toString());
        command.environment().put("XDG_DATA_HOME", state.toString());
        var started = launch(command, null, 12);
        return Map.of("id", started.id(), "pid", started.pid());
    }

    private static ArrayList<String> coreArguments(Path program, Path config, int rpc, String subnet) {
        return new ArrayList<>(List.of(program.toString(), "-c", config.toString(), "--no-listener",
                "--rpc-portal", "127.0.0.1:" + rpc, "--rpc-portal-whitelist", "127.0.0.1/32", "--disable-upnp",
                "true", "--disable-env-parsing", "--manual-routes", subnet, "--console-log-level", "off",
                "--file-log-level", "off"));
    }

    private record Started(String id, long pid) {}

    private Started launch(ProcessBuilder command, Pointer job, int stopTimeout) throws IOException {
        Child child = null;
        try {
            var process = command.redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
            child = new Child(process, job, stopTimeout);
            process.getOutputStream().close();
            if (job != null) WindowsJob.attach(job, process.pid());
            String identity = UUID.randomUUID().toString();
            children.put(identity, child);
            return new Started(identity, process.pid());
        } catch (IOException | RuntimeException | Error error) {
            if (child != null) child.close();
            else if (job != null) WindowsJob.release(job);
            throw error;
        }
    }

    private static final String LINUX_CHILD_DEATH = """
            import ctypes, os, signal, sys
            native = ctypes.CDLL(None)
            if native.prctl(38, 1, 0, 0, 0) != 0 or native.prctl(1, signal.SIGKILL, 0, 0, 0) != 0:
                sys.exit(1)
            if os.getppid() != int(sys.argv[1]):
                sys.exit(1)
            os.execv(sys.argv[2], sys.argv[2:])
            """;

    private Object status(Map<String, Object> args) {
        Child child = children.get(args.get("id"));
        if (child == null) return -1;
        return child.process().isAlive() ? null : child.process().exitValue();
    }

    boolean stop(Map<String, Object> args) {
        Child child = children.remove(args.get("id"));
        if (child == null) return false;
        child.close();
        return true;
    }

    @PreDestroy
    void close() {
        commands.shutdownNow();
        // At JVM shutdown the named job handles are also closed by Windows.
        for (String identity : children.keySet()) stop(Map.of("id", identity));
    }

    private record Child(Process process, Pointer job, int stopTimeout) {
        void close() {
            if (job != null) WindowsJob.release(job);
            if (!process.isAlive()) return;
            process.destroy();
            try {
                if (!process.waitFor(stopTimeout, TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                    process.waitFor(5, TimeUnit.SECONDS);
                }
            } catch (InterruptedException error) {
                process.destroyForcibly();
                Thread.currentThread().interrupt();
            }
        }
    }

    private static ProcessBuilder builder(List<String> argv, Path cwd) {
        return new ProcessBuilder(argv).directory(cwd.toFile()).redirectError(ProcessBuilder.Redirect.DISCARD);
    }

    private Object rpc(Map<String, Object> args) throws IOException, InterruptedException, ExecutionException {
        Path tool = path(args.get("binary"));
        int port = port(args.get("rpc"));
        List<String> command = command(args.get("command"));
        return rpc(tool, port, command);
    }

    Object rpc(Path tool, int port, List<String> command) throws IOException, InterruptedException, ExecutionException {
        if (LINUX && EasyTierPrivateFiles.Linux.INSTANCE.geteuid() == 0) {
            tool = trustedTool(tool);
            requireUnprivileged(tool);
        }
        var argv = new ArrayList<>(List.of(tool.toString(), "-p", "127.0.0.1:" + port, "-o", "json"));
        argv.addAll(command);
        byte[] response = output(argv, tool.getParent(), 3);
        return mapper.readValue(response, Object.class);
    }

    boolean alive(String identity) {
        Child child = children.get(identity);
        return child != null && child.process().isAlive();
    }

    private static List<String> command(Object value) {
        if (!(value instanceof List<?> words) || !words.stream().allMatch(String.class::isInstance)) {
            throw new IllegalArgumentException("Invalid EasyTier command");
        }
        List<String> result = words.stream().map(String.class::cast).toList();
        if (result.equals(List.of("route")) || result.equals(List.of("credential", "list"))) return result;
        if (result.size() == 4 && result.subList(0, 3).equals(List.of("credential", "revoke", "--"))
                && result.get(3).matches("[0-9a-fA-F-]{1,64}")) return result;
        if (result.size() == 6 && result.subList(0, 3).equals(List.of("credential", "generate", "--ttl"))
                && result.get(3).matches("[1-9][0-9]*") && result.get(4).equals("--reusable")
                && Set.of("true", "false").contains(result.get(5))) return result;
        throw new IllegalArgumentException("Invalid EasyTier command");
    }

    static byte[] output(List<String> argv, Path cwd, int seconds)
            throws IOException, InterruptedException, ExecutionException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        Process process = builder(argv, cwd).start();
        try (var stream = process.getInputStream()) {
            process.getOutputStream().close();
            var reader = new FutureTask<>(() -> stream.readNBytes(MAX_RPC_BYTES + 1));
            var thread = new Thread(reader, "fqdb-easytier-rpc");
            thread.setDaemon(true);
            thread.start();
            if (!process.waitFor(seconds, TimeUnit.SECONDS) || process.exitValue() != 0) {
                throw new IOException("EasyTier runtime command did not complete");
            }
            byte[] bytes;
            try {
                bytes = reader.get(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            } catch (TimeoutException timeout) {
                throw new IOException("EasyTier runtime command response timed out");
            }
            if (bytes.length > MAX_RPC_BYTES) throw new IOException("EasyTier runtime response too large");
            return bytes;
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }

    private static final String SYSTEM_PATH = "/usr/sbin:/sbin:/usr/bin:/bin";

    static Path trustedTool(Path candidate) throws IOException {
        if (!candidate.isAbsolute() || !Files.isExecutable(candidate) || !Files.isRegularFile(candidate))
            throw new IOException("Unavailable system tool");
        Path real = candidate.toRealPath();
        for (Path cursor = real; cursor != null; cursor = cursor.getParent()) {
            var attributes = Files.readAttributes(cursor, "unix:uid,mode", java.nio.file.LinkOption.NOFOLLOW_LINKS);
            if ((int) attributes.get("uid") != 0 || ((int) attributes.get("mode") & 022) != 0)
                throw new IOException("Unsafe ownership or permissions for privileged tool");
        }
        return real;
    }

    static Path onPath(String filename) {
        boolean privileged = LINUX && EasyTierPrivateFiles.Linux.INSTANCE.geteuid() == 0;
        String path = privileged ? SYSTEM_PATH : System.getenv("PATH");
        if (path == null) return null;
        for (String entry : path.split(java.io.File.pathSeparator, -1)) {
            if (entry.isBlank() || !Path.of(entry).isAbsolute()) continue;
            Path candidate = Path.of(entry).resolve(filename);
            if (!Files.isRegularFile(candidate) || !Files.isExecutable(candidate)) continue;
            if (!privileged) return candidate;
            try { return trustedTool(candidate); }
            catch (IOException unsafe) { /* Continue only in fixed system directories. */ }
        }
        return null;
    }

    static List<String> findRuntime() throws InterruptedException {
        if (!LINUX) return List.of();
        var paths = new ArrayList<String>();
        for (String name : List.of("easytier-core", "easytier-cli")) {
            try {
                Path program = onPath(name);
                if (program == null) return List.of();
                program = program.toRealPath();
                requireUnprivileged(program);
                String version = new String(output(List.of(program.toString(), "--version"), program.getParent(), 5),
                        StandardCharsets.UTF_8).strip();
                if (!version.equals(name + " " + BUILD)) return List.of();
                paths.add(program.toString());
            } catch (IOException | ExecutionException error) {
                return List.of();
            }
        }
        return paths;
    }

    private static void requireUnprivileged(Path program) throws IOException {
        int mode = (int) Files.getAttribute(program, "unix:mode");
        if ((mode & 06000) != 0) throw new IOException("Privileged EasyTier runtime executable");
        long bytes = LinuxLibC.INSTANCE.getxattr(program.toString(), "security.capability", null, 0);
        if (bytes > 0) throw new IllegalArgumentException("请使用未授予额外权限的 EasyTier 官方运行文件。");
        if (bytes < 0) {
            int errno = Native.getLastError();
            if (errno != 61 && errno != 95) throw new IOException("Unable to verify EasyTier runtime permissions");
        }
    }

    public interface LinuxLibC extends Library {
        LinuxLibC INSTANCE = Native.load("c", LinuxLibC.class);
        long getxattr(String path, String name, Pointer value, long size);
    }

    public interface Kernel32 extends StdCallLibrary {
        Kernel32 INSTANCE = Native.load("kernel32", Kernel32.class);
        Pointer CreateJobObjectW(Pointer attributes, Pointer name);
        boolean SetInformationJobObject(Pointer job, int category, Pointer memory, int bytes);
        Pointer OpenProcess(int access, boolean inherit, int processId);
        boolean AssignProcessToJobObject(Pointer job, Pointer process);
        boolean CloseHandle(Pointer handle);
    }

    static final class WindowsJob {
        static Pointer create() throws IOException {
            var api = Kernel32.INSTANCE;
            Pointer job = api.CreateJobObjectW(null, null);
            if (job == null) throw new IOException("Unable to create EasyTier process job");
            // JOBOBJECT_EXTENDED_LIMIT_INFORMATION on supported 64-bit Windows.
            try (var limits = new Memory(144)) {
                limits.clear();
                limits.setInt(16, 0x2000); // JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
                if (api.SetInformationJobObject(job, 9, limits, 144)) return job;
            }
            release(job);
            throw new IOException("Unable to protect the EasyTier process job");
        }

        static void attach(Pointer job, long pid) throws IOException {
            var api = Kernel32.INSTANCE;
            Pointer child = api.OpenProcess(0x0101, false, Math.toIntExact(pid)); // SET_QUOTA | TERMINATE
            if (child == null) throw new IOException("Unable to open the EasyTier process");
            try {
                if (!api.AssignProcessToJobObject(job, child)) throw new IOException("Unable to attach EasyTier process");
            } finally {
                api.CloseHandle(child);
            }
        }

        static void release(Pointer job) {
            Kernel32.INSTANCE.CloseHandle(job);
        }
    }
}
