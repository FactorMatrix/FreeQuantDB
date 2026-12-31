package org.freequantdb.infrastructure.easytier;

import org.freequantdb.infrastructure.network.NetworkManagement;
import org.freequantdb.common.SdkOperation;

import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** One opt-in connection per worker. Sharing peers reuse EasyTierSeedIngress to expose only their BT port. */
@Service
public final class EasyTierConnections {
    private final NetworkManagement rules;
    private final EasyTierLocalCore core;
    private final EasyTierClientRoutes routes;
    private final EasyTierPublicConfig publicConfig;
    private final EasyTierProfileRegistry registry;
    private final ConcurrentHashMap<String, Client> clients = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Supplier<Integer>> sharingPorts = new ConcurrentHashMap<>();
    private final ExecutorService io = Executors.newCachedThreadPool(task -> {
        var thread = new Thread(task, "fqdb-easytier-client-io");
        thread.setDaemon(true);
        return thread;
    });

    EasyTierConnections(NetworkManagement rules, EasyTierLocalCore core, EasyTierClientRoutes routes,
                        EasyTierPublicConfig publicConfig, EasyTierProfileRegistry registry) {
        this.rules = rules;
        this.core = core;
        this.routes = routes;
        this.publicConfig = publicConfig;
        this.registry = registry;
    }

    @SdkOperation("easytier.connection_prepare")
    public Object connectionPrepare(Map<String, Object> args) {
        return withClient(args, client -> client.prepare(args));
    }

    @SdkOperation("easytier.connection_apply")
    public Object connectionApply(Map<String, Object> args) {
        return withClient(args, client -> client.apply((String)args.get("ticket")));
    }

    @SdkOperation("easytier.connection_restore")
    public Object connectionRestore(Map<String, Object> args) {
        return withClient(args, client -> client.restore(args));
    }

    @SdkOperation("easytier.connection_status")
    public Object connectionStatus(Map<String, Object> args) {
        return withClient(args, Client::status);
    }

    @SdkOperation("easytier.connection_endpoints")
    public Object connectionEndpoints(Map<String, Object> args) {
        return withClient(args, client -> client.observation.getOrDefault("forwards", List.of()));
    }

    public void bindSharingPort(String owner, Supplier<Integer> sharingPort) {
        if (sharingPort == null) sharingPorts.remove(owner);
        else sharingPorts.put(owner, sharingPort);
    }

    @SdkOperation("easytier.connection_close")
    public Object connectionClose(Map<String, Object> args) {
        String owner = (String) args.get("owner");
        sharingPorts.remove(owner);
        Client old = clients.remove(owner);
        if (old != null) old.close();
        return true;
    }

    private <T> T withClient(Map<String,Object> args, java.util.function.Function<Client,T> action) {
        String owner = (String)args.get("owner");
        Client client = clients.computeIfAbsent(owner, ignored -> new Client(owner, Boolean.TRUE.equals(args.get("supported"))));
        synchronized (client) { return action.apply(client); }
    }

    @PreDestroy void stop() {
        sharingPorts.clear();
        clients.values().forEach(Client::close);
        clients.clear();
        io.shutdownNow();
    }

    private record Settings(Path directory, Path cache, Path connections, String interpreter) {
        static Settings read(Map<String, Object> args) {
            return new Settings(EasyTierProcess.path(args.get("directory")), EasyTierProcess.path(args.get("cache")),
                    EasyTierProcess.path(args.get("connections")), (String) args.get("interpreter"));
        }
    }

    private record Change(String ticket, String profile, boolean enabled, Settings settings, Map<String, Object> custom) {}

    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(Object value) { return (Map<String, Object>) value; }

    private final class Client {
        final String owner;
        final boolean supported;
        String selected = "public";
        boolean enabled;
        String network;
        Map<String, Object> observation = Map.of();
        Change prepared;
        Change active;
        Change next;
        Thread thread;
        boolean closed;

        Client(String owner, boolean supported) {
            this.owner = owner;
            this.supported = supported;
        }

        Object prepare(Map<String, Object> args) {
            var request = new LinkedHashMap<>(args);
            request.put("supported", supported);
            request.put("currentProfile", selected);
            request.put("enabled", enabled);
            request.put("active", active != null && !observation.containsKey("error"));
            var plan = map(rules.networkClient(request));
            if (plan.get("action").equals("none")) return Map.of("unchanged", true);
            String profile = (String) plan.get("profile");
            var settings = Settings.read(args);
            Map<String, Object> custom = null;
            if (!plan.get("profileRead").equals("none")) {
                var input = Map.<String, Object>of("id", profile, "directory", settings.directory().toString(),
                        "connections", settings.connections().toString());
                if (plan.get("profileRead").equals("load")) custom = map(registry.loadProfile(input));
                else registry.getProfile(input);
            }
            String ticket = UUID.randomUUID().toString();
            prepared = new Change(ticket, profile, Boolean.TRUE.equals(args.get("enable")), settings, custom);
            return Map.of("ticket", ticket, "profile", profile, "enabled", prepared.enabled());
        }

        Object apply(String ticket) {
            if (prepared == null || !prepared.ticket().equals(ticket)) throw new IllegalArgumentException("组网设置已变更，请重试。");
            Change change = prepared;
            prepared = null;
            return change(change);
        }

        Object restore(Map<String, Object> args) {
            if (!supported) return status();
            return change(new Change("", (String) args.get("profile"), Boolean.TRUE.equals(args.get("enabled")), Settings.read(args), null));
        }

        private Object change(Change change) {
            selected = change.profile();
            enabled = change.enabled();
            network = null;
            active = next = enabled ? change : null;
            observation = enabled ? Map.of("starting", true) : Map.of();
            notifyAll();
            if (enabled && thread == null) {
                thread = new Thread(this::drain, "fqdb-easytier-client");
                thread.setDaemon(true);
                thread.start();
            }
            return status();
        }

        Map<String, Object> status() {
            var result = new LinkedHashMap<String, Object>();
            result.put("supported", supported);
            result.put("enabled", enabled);
            result.put("profile_id", selected);
            result.put("network_name", network);
            for (String flag : List.of("starting", "waiting", "connected")) result.put(flag, Boolean.TRUE.equals(observation.get(flag)));
            result.put("peers", ((List<?>) observation.getOrDefault("forwards", List.of())).size());
            result.put("error", observation.get("error"));
            result.put("virtual_ip", observation.get("virtual_ip"));
            result.put("bt_port", observation.get("bt_port"));
            result.put("sharing", Boolean.TRUE.equals(observation.get("sharing")));
            result.put("seed_nodes", observation.getOrDefault("seed_nodes", List.of()));
            result.put("updated_at", Boolean.TRUE.equals(result.get("waiting")) || Boolean.TRUE.equals(result.get("connected"))
                    ? observation.get("observed_at") : null);
            return result;
        }

        void drain() {
            for (;;) {
                Change change;
                synchronized (this) {
                    change = next;
                    next = null;
                    if (change == null) {
                        thread = null;
                        notifyAll();
                        return;
                    }
                }
                try {
                    run(change);
                } catch (IOException error) {
                    fail(change, "EasyTier 启动或连接失败，请重试。");
                } catch (RuntimeException error) {
                    fail(change, error instanceof IllegalArgumentException && error.getMessage() != null
                            ? error.getMessage() : "EasyTier 启动或连接失败，请重试。");
                } catch (InterruptedException error) {
                    if (!closed) fail(change, "EasyTier 启动或连接已中断。");
                }
            }
        }

        synchronized void fail(Change change, String error) {
            if (change == active) observation = Map.of("error", error);
        }

        private synchronized boolean isActive(Change change) {
            return change == active;
        }

        private void run(Change change) throws IOException, InterruptedException {
            Settings settings = change.settings();
            var root = new org.freequantdb.infrastructure.sqlite.WorkerRoot(settings.directory().getParent());
            Map<String, Object> profile = change.custom();
            if (change.profile().equals("public")) {
                profile = map(publicConfig.read(settings.directory()));
                if (profile == null) throw new IllegalArgumentException("当前数据目录没有可用的公开组网配置，请先刷新公共节点或导入 easytier.json。");
            } else if (profile == null) {
                profile = map(registry.loadProfile(Map.of("id", change.profile(),
                        "directory", settings.directory().toString(), "connections", settings.connections().toString())));
            }
            if (profile.get("ipv4_subnet") == null || !(profile.get("bootstrap") instanceof List<?> endpoints) || endpoints.isEmpty())
                throw new IllegalArgumentException("组网配置缺少网络地址或可用入口。");
            synchronized (this) {
                if (change != active) return;
                network = (String) profile.get("network_name");
            }
            List<Path> binaries = core.binaries(settings.cache().resolve("easytier-runtime"));
            synchronized (this) {
                if (change != active) return;
            }
            String joinHostname = "fqdb-join-" + UUID.randomUUID().toString().replace("-", "").substring(0, 16);
            root.checked();
            Files.createDirectories(settings.cache());
            Supplier<Integer> sharingPort = sharingPorts.get(owner);
            if (sharingPort == null) {
                try (var session = core.new Session(binaries, settings.cache(), profile, joinHostname, true, null, null, settings.interpreter())) {
                    monitor(change, root, session, profile, joinHostname, null, null, null);
                }
                return;
            }
            try (var bridge = new EasyTierSeedIngress(sharingPort, io)) {
                while (isActive(change)) {
                    root.checked();
                    Integer advertised = bridge.ready() ? bridge.port() : null;
                    String hostname = advertised == null ? joinHostname : "fqdb-bt-v1-" + advertised;
                    try (var session = core.new Session(binaries, settings.cache(), profile, hostname, true, advertised, null, settings.interpreter())) {
                        monitor(change, root, session, profile, hostname, advertised, bridge, sharingPort);
                    }
                    synchronized (this) {
                        if (isActive(change)) wait(500);
                    }
                }
            }
        }

        private void monitor(Change change, org.freequantdb.infrastructure.sqlite.WorkerRoot root,
                             EasyTierLocalCore.Session session, Map<String, Object> profile,
                             String hostname, Integer advertised, EasyTierSeedIngress bridge,
                             Supplier<Integer> sharingPort) throws IOException, InterruptedException {
            var args = new LinkedHashMap<String, Object>();
            args.put("core", session.identity);
            args.put("cli", session.cli.toString());
            args.put("rpc", session.rpc);
            args.put("proxy", session.proxy);
            args.put("hostname", hostname);
            args.put("subnet", profile.get("ipv4_subnet"));
            args.put("peer_endpoint", profile.get("peer_endpoint"));
            Object id = routes.clientRoutesStart(args);
            try {
                long lastChecked = System.nanoTime();
                long lastPortCheck = lastChecked;
                while (isActive(change)) {
                    long now = System.nanoTime();
                    if (now - lastChecked >= TimeUnit.SECONDS.toNanos(5)) {
                        root.checked();
                        lastChecked = now;
                    }
                    boolean portChanged = false;
                    if (bridge != null && now - lastPortCheck >= TimeUnit.SECONDS.toNanos(1)) {
                        portChanged = (advertised != null) != (sharingPort.get() != null);
                        lastPortCheck = now;
                    }
                    if (portChanged) return;
                    synchronized (this) {
                        if (change != active) return;
                        var observed = new LinkedHashMap<String, Object>(map(routes.clientRoutesGet(Map.of("id", id))));
                        if (bridge != null) {
                            boolean online = Boolean.TRUE.equals(observed.get("connected"));
                            if (online && advertised != null) bridge.enable();
                            else bridge.pause();
                            observed.put("bt_port", advertised);
                            observed.put("sharing", online && advertised != null);
                        }
                        observation = observed;
                        if (observation.containsKey("error")) return;
                        wait(500);
                    }
                }
            } finally {
                if (bridge != null) bridge.pause();
                routes.clientRoutesStop(Map.of("id", id));
            }
        }

        void close() {
            Thread old;
            synchronized (this) {
                closed = true;
                active = next = prepared = null;
                observation = Map.of();
                notifyAll();
                old = thread;
            }
            if (old != null) {
                old.interrupt();
                try {
                    old.join(5000);
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }
}
