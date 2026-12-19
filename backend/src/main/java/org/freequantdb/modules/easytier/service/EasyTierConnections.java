package org.freequantdb.modules.easytier.service;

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

/** One opt-in connection per worker. Switching hides old routes immediately and drains its core before reconnecting. */
@Service
public final class EasyTierConnections {
    private final NetworkManagement rules;
    private final EasyTierLocalCore core;
    private final EasyTierClientRoutes routes;
    private final EasyTierPublicConfig publicConfig;
    private final EasyTierProfileRegistry registry;
    private final ConcurrentHashMap<String, Client> clients = new ConcurrentHashMap<>();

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
        return easyTierConnections(Step.CONNECTION_PREPARE, args);
    }

    @SdkOperation("easytier.connection_apply")
    public Object connectionApply(Map<String, Object> args) {
        return easyTierConnections(Step.CONNECTION_APPLY, args);
    }

    @SdkOperation("easytier.connection_restore")
    public Object connectionRestore(Map<String, Object> args) {
        return easyTierConnections(Step.CONNECTION_RESTORE, args);
    }

    @SdkOperation("easytier.connection_status")
    public Object connectionStatus(Map<String, Object> args) {
        return easyTierConnections(Step.CONNECTION_STATUS, args);
    }

    @SdkOperation("easytier.connection_endpoints")
    public Object connectionEndpoints(Map<String, Object> args) {
        return easyTierConnections(Step.CONNECTION_ENDPOINTS, args);
    }

    @SdkOperation("easytier.connection_close")
    public Object connectionClose(Map<String, Object> args) {
        return easyTierConnections(Step.CONNECTION_CLOSE, args);
    }

    private enum Step {
        CONNECTION_PREPARE, CONNECTION_APPLY, CONNECTION_RESTORE, CONNECTION_STATUS,
        CONNECTION_ENDPOINTS, CONNECTION_CLOSE
    }

    private Object easyTierConnections(Step operation, Map<String, Object> args) {
        String owner = (String) args.get("owner");
        boolean supported = Boolean.TRUE.equals(args.get("supported"));
        if (operation == Step.CONNECTION_CLOSE) {
            Client old = clients.remove(owner);
            if (old != null) old.close();
            return true;
        }
        Client client = clients.computeIfAbsent(owner, ignored -> new Client(supported));
        synchronized (client) {
            return switch (operation) {
                case CONNECTION_PREPARE -> client.prepare(args);
                case CONNECTION_APPLY -> client.apply((String) args.get("ticket"));
                case CONNECTION_RESTORE -> client.restore(args);
                case CONNECTION_STATUS -> client.status();
                case CONNECTION_ENDPOINTS -> client.observation.getOrDefault("forwards", List.of());
                default -> throw new IllegalArgumentException("Unknown EasyTier connection operation");
            };
        }
    }

    @PreDestroy void stop() {
        clients.values().forEach(Client::close);
        clients.clear();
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

        Client(boolean supported) { this.supported = supported; }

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
                if (plan.get("profileRead").equals("load")) custom = map(registry.execute(EasyTierProfileRegistry.Step.PROFILE_LOAD, input));
                else registry.execute(EasyTierProfileRegistry.Step.PROFILE_GET, input);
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

        void run(Change change) throws IOException, InterruptedException {
            Settings settings = change.settings();
            var root = new org.freequantdb.infrastructure.sqlite.WorkerRoot(settings.directory().getParent());
            Map<String, Object> profile = change.custom();
            if (change.profile().equals("public")) {
                profile = map(publicConfig.read(settings.directory()));
                if (profile == null) throw new IllegalArgumentException("当前数据目录没有可用的公开组网配置，请先刷新公共节点或导入 easytier.json。");
            } else if (profile == null) {
                profile = map(registry.execute(EasyTierProfileRegistry.Step.PROFILE_LOAD, Map.of("id", change.profile(),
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
            String hostname = "fqdb-join-" + UUID.randomUUID().toString().replace("-", "").substring(0, 16);
            root.checked();
            Files.createDirectories(settings.cache());
            try (var session = core.new Session(binaries, settings.cache(), profile, hostname, true, null, null, settings.interpreter())) {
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
                    synchronized (this) {
                        long lastChecked = System.nanoTime();
                        while (change == active) {
                            if (System.nanoTime() - lastChecked >= java.util.concurrent.TimeUnit.SECONDS.toNanos(5)) {
                                root.checked();
                                lastChecked = System.nanoTime();
                            }
                            observation = map(routes.clientRoutesGet(Map.of("id", id)));
                            if (observation.containsKey("error")) return;
                            wait(500);
                        }
                    }
                } finally {
                    routes.clientRoutesStop(Map.of("id", id));
                }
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
