package org.freequantdb.runtime;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.sqlite.RootFileLock;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.settings.service.RootSettings;
import org.freequantdb.modules.storage.model.LocalFileEvidence;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.URI;
import java.nio.channels.DatagramChannel;
import java.nio.channels.ServerSocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** Discovers the exact local data-root owner and serializes detached platform launches. */
@Service
final class WorkerProcesses implements ManagementDomain {
    private final ObjectMapper mapper;
    private final RootSettings settings;
    private final AsyncOperations jobs;
    private final ExecutorService startup = Executors.newFixedThreadPool(2);

    WorkerProcesses(RootSettings settings, ObjectMapper mapper, AsyncOperations jobs) {
        this.mapper = mapper;
        this.settings = settings;
        this.jobs = jobs;
    }

    @Override public Set<String> operations() {
        return Set.of("worker.logs", "worker.endpoint", "worker.start", "worker.alive", "worker.container_prepare");
    }

    @Override public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "worker.logs" -> tail(args);
            case "worker.endpoint" -> endpoint(Path.of((String) args.get("root")));
            case "worker.start" -> {
                if (!(args.get("port") instanceof Integer port) || port < 0 || port > 65535)
                    throw new IllegalArgumentException("Service port must be an integer between 0 and 65535");
                yield jobs.submit(startup, () -> ensure(args, port));
            }
            case "worker.alive" -> alive(((Number) args.get("pid")).longValue());
            case "worker.container_prepare" -> {
                int web = port("FQDB_WEB_PORT", args.get("web"), 8787);
                int bt = port("FQDB_BT_PORT", args.get("bt"), 46881);
                if (web == bt) throw new IllegalArgumentException("FQDB_WEB_PORT and FQDB_BT_PORT must be different");
                var guard = new WorkerRoot(Path.of((String)args.get("root")));
                try {
                    var config = LocalFileEvidence.checked(guard.checked(),".state/config.json");
                    try (var lock = RootFileLock.acquire(config.resolveSibling("config.json.lock"))) {
                        guard.checked();
                        var current = settings.readAt(config);
                        if (Boolean.TRUE.equals(current.get("auto_seed"))) bind(bt);
                        String listen = "0.0.0.0:" + bt;
                        if (!listen.equals(current.get("listen"))) {
                            guard.checked();
                            settings.writeAt(config,Map.of("listen",listen));
                        }
                    }
                } catch (IOException e) { throw new IllegalArgumentException("Cannot prepare container listener",e); }
                yield Map.of("web", web, "bt", bt);
            }
            default -> throw new IllegalArgumentException("Unknown worker operation");
        };
    }

    static boolean alive(long pid) {
        if (pid < 1 || ProcessHandle.of(pid).filter(ProcessHandle::isAlive).isEmpty()) return false;
        if (System.getProperty("os.name").equalsIgnoreCase("Linux")) {
            try {
                String stat = Files.readString(Path.of("/proc", Long.toString(pid), "stat"));
                return stat.charAt(stat.lastIndexOf(')') + 2) != 'Z';
            } catch (java.nio.file.NoSuchFileException absent) { return false; }
            catch (IOException | IndexOutOfBoundsException ignored) {}
        }
        return true;
    }

    private static int port(String name, Object raw, int fallback) {
        try {
            long value = raw == null ? fallback : Long.parseLong(raw.toString().strip());
            if (value > 0 && value <= 65535) return (int) value;
        } catch (NumberFormatException ignored) {}
        throw new IllegalArgumentException(name + " must be an integer from 1 to 65535");
    }

    private static void bind(int port) {
        var endpoint = new InetSocketAddress("0.0.0.0", port);
        try (var tcp = ServerSocketChannel.open()) {
            tcp.setOption(java.net.StandardSocketOptions.SO_REUSEADDR, true);
            tcp.bind(endpoint);
        } catch (IOException error) { throw new IllegalArgumentException("Could not bind BT SOCK_STREAM port " + port + ": " + error.getMessage()); }
        try (var udp = DatagramChannel.open(java.net.StandardProtocolFamily.INET)) { udp.bind(endpoint); }
        catch (IOException error) { throw new IllegalArgumentException("Could not bind BT SOCK_DGRAM port " + port + ": " + error.getMessage()); }
    }

    private static Map<String, String> tail(Map<String, Object> args) {
        Path root = Path.of((String) args.get("root"));
        try (var channel = java.nio.channels.FileChannel.open(LocalFileEvidence.checked(root, ".state/logs/service.log"))) {
            channel.position(Math.max(0, channel.size() - 32000));
            var buffer = java.nio.ByteBuffer.allocate(32000);
            while (buffer.hasRemaining() && channel.read(buffer) > 0) {}
            return Map.of("text", java.nio.charset.StandardCharsets.UTF_8.decode(buffer.flip()).toString());
        } catch (java.nio.file.NoSuchFileException absent) {
            return Map.of("text", Boolean.TRUE.equals(args.get("foreground"))
                    ? "Foreground service: logs are written to its terminal" : "No service has been started");
        } catch (IOException error) { throw new IllegalArgumentException("Could not read service log: " + error.getMessage()); }
    }

    private Map<String, Object> endpoint(Path root) {
        HttpURLConnection connection = null;
        try {
            Path file = LocalFileEvidence.checked(root, ".state/state/service.json");
            if (!Files.isRegularFile(file)) return null;
            Map<String, Object> record = mapper.readValue(file.toFile(), new TypeReference<>() {});
            if (!(record.get("token") instanceof String token) || !(record.get("url") instanceof String url)) return null;
            if (!(record.get("pid") instanceof Number pid) || !alive(pid.longValue())) return null;
            URI uri = URI.create(url);
            if (!"http".equals(uri.getScheme()) || !"127.0.0.1".equals(uri.getHost()) || uri.getPort() < 1
                    || uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null || !uri.getPath().isEmpty()) return null;
            connection = (HttpURLConnection) uri.resolve("/api/health").toURL().openConnection(Proxy.NO_PROXY);
            connection.setRequestProperty("Authorization", "Bearer " + token);
            connection.setInstanceFollowRedirects(false);
            connection.setConnectTimeout(1000);
            connection.setReadTimeout(1000);
            if (connection.getResponseCode() / 100 != 2) return null;
            try (var input = connection.getInputStream()) {
                var health = mapper.readTree(input.readNBytes(32768));
                return health.path("pid").asLong() == pid.longValue() && root.toString().equals(health.path("data_dir").textValue()) ? record : null;
            }
        } catch (IOException | RuntimeException unavailable) { return null; }
        finally { if (connection != null) connection.disconnect(); }
    }

    private Map<String, Object> ensure(Map<String, Object> args, int port) {
        WorkerRoot guard = new WorkerRoot(Path.of((String) args.get("root")));
        Path root = guard.checked();
        var active = endpoint(root);
        if (active != null) return Map.of("endpoint", active);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
        ProcessHandle child = null;
        try (var startupLock = RootFileLock.acquire(LocalFileEvidence.checked(root, ".state/state/startup.lock"), 45)) {
            while (true) {
                guard.checked();
                active = endpoint(root);
                if (active != null) return Map.of("endpoint", active);
                try (var ownerLock = RootFileLock.acquire(LocalFileEvidence.checked(root, ".state/state/service.lock"), 0)) { break; }
                catch (RootFileLock.Busy shuttingDown) {
                    if (System.nanoTime() >= deadline) throw new IOException("Existing owner has not finished stopping; inspect service.log");
                    Thread.sleep(100);
                }
            }
            String executable = ProcessHandle.current().info().command()
                    .orElseThrow(() -> new IOException("Cannot locate current Java executable"));
            Path jar = Path.of(System.getProperty("java.class.path")).toAbsolutePath();
            if (!Files.isRegularFile(jar)) throw new IOException("Expected executable FreeQuantDB JAR");
            var log = LocalFileEvidence.checked(root, ".state/logs/service.log");
            var launch = new ProcessBuilder(executable,"-jar",jar.toString(),"service","run","--data-dir",root.toString());
            if (args.containsKey("listen")) launch.environment().put("FQDB_INITIAL_LISTEN",
                    org.freequantdb.infrastructure.network.ListenAddress.parse(args.get("listen")).toString());
            else launch.environment().remove("FQDB_INITIAL_LISTEN");
            launch.environment().put("FQDB_WEB_PORT",Integer.toString(port));
            for (String key : java.util.List.of("FQDB_USER_CONFIG","FQDB_DATA_DIR","FQDB_DEFAULT_CATALOG_SOURCE")) {
                if (args.get(key) instanceof String value) launch.environment().put(key,value);
            }
            var process = launch.redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile())).start();
            child = process.toHandle();
            process.getOutputStream().close();
            while (System.nanoTime() < deadline && child != null && child.isAlive()) {
                guard.checked();
                active = endpoint(root);
                if (active != null) { child = null; return Map.of("endpoint", active); }
                Thread.sleep(100);
            }
            throw new IOException("Service failed to start; see " + root.resolve(".state/logs/service.log"));
        } catch (IOException error) {
            throw new IllegalArgumentException(error.getMessage(), error);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalArgumentException("Starting the data worker was interrupted");
        } finally {
            if (child != null && child.isAlive()) {
                child.destroy();
                try { child.onExit().get(10, TimeUnit.SECONDS); }
                catch (java.util.concurrent.TimeoutException timeout) { child.destroyForcibly(); }
                catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); child.destroyForcibly(); }
                catch (java.util.concurrent.ExecutionException ignored) {}
            }
        }
    }

    @PreDestroy void close() { startup.shutdownNow(); }
}
