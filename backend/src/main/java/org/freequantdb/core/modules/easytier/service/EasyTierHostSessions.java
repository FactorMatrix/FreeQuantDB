package org.freequantdb.core.network.easytier;

import jakarta.annotation.PreDestroy;
import org.freequantdb.core.jobs.AsyncOperations;
import org.freequantdb.core.management.EasyTierRoutes;
import org.freequantdb.core.management.ManagementDomain;
import org.freequantdb.core.management.NetworkManagement;
import org.freequantdb.core.torrent.TorrentSessions;
import org.freequantdb.core.storage.WorkerRoot;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** Serve named no-TUN networks with a live libtorrent listener, private credential RPC and bounded localhost ingress. */
@Service
final class EasyTierHostSessions implements ManagementDomain {
    private final NetworkManagement rules;
    private final EasyTierRoutes routes;
    private final EasyTierProcess processes;
    private final EasyTierLocalCore local;
    private final TorrentSessions torrents;
    private final AsyncOperations jobs;
    private final EasyTierManagedNetworks profiles;
    private final Map<String, Owner> owners = new ConcurrentHashMap<>();
    private final ExecutorService io = Executors.newCachedThreadPool(task -> {
        var thread = new Thread(task, "fqdb-easytier-host-io");
        thread.setDaemon(true);
        return thread;
    });

    EasyTierHostSessions(NetworkManagement rules, EasyTierRoutes routes, EasyTierProcess processes, EasyTierLocalCore local,
                         TorrentSessions torrents, AsyncOperations jobs, EasyTierManagedNetworks profiles) {
        this.rules = rules;
        this.routes = routes;
        this.processes = processes;
        this.local = local;
        this.torrents = torrents;
        this.jobs = jobs;
        this.profiles = profiles;
    }

    @Override public Set<String> operations() {
        return Set.of("easytier.host_status", "easytier.host_start", "easytier.host_stop", "easytier.host_active",
                "easytier.host_authorize", "easytier.host_close", "easytier.host_credentials");
    }

    @Override public Object handle(String operation, Map<String, Object> args) {
        String key = (String) args.get("owner");
        if (operation.equals("easytier.host_close")) {
            var owner = owners.remove(key);
            return jobs.submit(() -> {
                if (owner != null) owner.close();
                return Map.of();
            });
        }
        if (operation.equals("easytier.host_active") && !owners.containsKey(key)) return false;
        if (operation.equals("easytier.host_status") && !owners.containsKey(key) && args.get("id") == null) return List.of();
        var owner = owners.computeIfAbsent(key, ignored -> new Owner());
        String id = (String) args.get("id");
        if (operation.equals("easytier.host_credentials")) {
            return jobs.submit(() -> Map.of("value", owner.credentials(id, args)));
        }
        synchronized (owner) {
            var host = owner.hosts.get(id);
            return switch (operation) {
                case "easytier.host_authorize" -> {
                    String session = (String) args.get("session");
                    if (!Objects.equals(session, owner.session)) {
                        owner.session = session;
                        for (Host entry : owner.hosts.values()) entry.revokeIngress();
                    }
                    yield true;
                }
                case "easytier.host_active" -> owner.hosts.values().stream().anyMatch(Host::alive);
                case "easytier.host_status" -> id == null ? owner.hosts.values().stream().map(Host::status).toList()
                        : (host == null ? new Host(id, owner) : host).status();
                case "easytier.host_start" -> {
                    if (owner.transition("start", host, args).equals("none")) yield host.status();
                    var next = new Host(id, owner);
                    next.start(args);
                    owner.hosts.put(id, next);
                    yield next.status();
                }
                case "easytier.host_stop" -> {
                    String decision = owner.transition("stop", host, args);
                    if (host != null) host.stop(decision);
                    yield (host == null ? new Host(id, owner) : host).status();
                }
                default -> throw new IllegalArgumentException("Unknown EasyTier host operation");
            };
        }
    }

    @PreDestroy void close() {
        owners.values().forEach(Owner::close);
        owners.clear();
        io.shutdownNow();
    }

    private final class Owner {
        final Map<String, Host> hosts = new LinkedHashMap<>();
        volatile String session;
        boolean closing;

        String transition(String action, Host host, Map<String, Object> args) {
            return (String) rules.handle("network.host", Map.of("action", action, "known", host != null,
                    "supported", Boolean.TRUE.equals(args.get("supported")), "closing", closing, "alive", host != null && host.alive()));
        }

        Object credentials(String id, Map<String, Object> args) {
            Host host;
            synchronized (this) { host = hosts.get(id); }
            if (host == null) throw requireCredentialHost();
            return EasyTierHostCredentials.execute((String) args.get("action"), args, host::credential);
        }

        void close() {
            List<Host> list;
            synchronized (this) {
                closing = true;
                session = null;
                list = new ArrayList<>(hosts.values());
                for (Host host : list) host.stop("signal");
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(7);
            for (Host host : list) {
                long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
                if (remaining <= 0) break;
                try { if (host.thread != null) host.thread.join(remaining); }
                catch (InterruptedException error) { Thread.currentThread().interrupt(); return; }
            }
        }
    }

    private static IllegalArgumentException requireCredentialHost() {
        return new IllegalArgumentException("请先启动使用独立凭据的自建组网。");
    }

    private final class Host {
        final String id;
        final Owner owner;
        String name;
        String state = "stopped";
        String ip;
        Integer port;
        Object peers;
        String error;
        volatile boolean stopped;
        Thread thread;
        EasyTierSeedIngress ingress;
        EasyTierLocalCore.Session control;

        Host(String id, Owner owner) { this.id = id; this.owner = owner; }

        boolean alive() { return thread != null && thread.isAlive(); }

        synchronized Map<String, Object> status() {
            var fields = new LinkedHashMap<String, Object>();
            fields.put("id", id);
            fields.put("network_name", name);
            fields.put("state", state);
            fields.put("virtual_ip", ip);
            fields.put("port", port);
            fields.put("connected_peers", peers);
            fields.put("error", error);
            return fields;
        }

        @SuppressWarnings("unchecked")
        void start(Map<String, Object> args) {
            Map<String, Object> profile;
            Path directory;
            try {
                Path base = EasyTierProcess.path(args.get("hosts"));
                profile = (Map<String, Object>) profiles.execute("easytier.host_load", args);
                directory = base.resolve(id);
                EasyTierPrivateFiles.secure(directory);
            } catch (IOException error) {
                throw new IllegalArgumentException("无法访问本机组网配置。", error);
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new IllegalArgumentException("本机组网启动已中断。");
            }
            name = (String) profile.get("network_name");
            state = "starting";
            Path root = EasyTierProcess.path(args.get("root"));
            var interpreter = (String) args.get("interpreter");
            thread = new Thread(() -> run(profile, directory, root, interpreter), "fqdb-easytier-host");
            thread.setDaemon(true);
            thread.start();
        }

        synchronized void revokeIngress() {
            if (ingress != null) ingress.pause();
        }

        synchronized void stop(String action) {
            if (action.equals("signal")) {
                stopped = true;
                revokeIngress();
                update("stopping", null, null, null, null, null);
                notifyAll();
            } else if (action.equals("mark_stopped")) update("stopped", null, null, null, null, null);
        }

        synchronized void update(String state, String ip, Integer port, Object peers, String error, EasyTierLocalCore.Session control) {
            if (stopped && (state.equals("online") || state.equals("starting"))) return;
            this.state = state;
            this.ip = ip;
            this.port = port;
            this.peers = peers;
            this.error = error;
            this.control = control;
        }

        void run(Map<String, Object> profile, Path directory, Path root, String interpreter) {
            String message = null;
            try {
                WorkerRoot storage = new WorkerRoot(root);
                List<Path> binaries = local.binaries(root.resolve(".state/cache/easytier-runtime"));
                if (stopped) return;
                Path credentials = null;
                if ("credential".equals(profile.get("auth_mode"))) {
                    credentials = directory.resolve("credentials.json");
                    try { EasyTierPrivateFiles.regular(credentials); } catch (NoSuchFileException ignored) { }
                }
                try (var bridge = new EasyTierSeedIngress(() -> torrents.seedingPort(owner.session), io)) {
                    synchronized (this) { ingress = bridge; }
                    while (!stopped) {
                        storage.checked();
                        update("starting", null, null, null, null, null);
                        Integer advertised = bridge.ready() ? bridge.port() : null;
                        String hostname = advertised == null ? "fqdb-host-" + id.substring(0, Math.min(16, id.length())) : "fqdb-bt-v1-" + advertised;
                        try (var session = local.new Session(binaries, directory, profile, hostname, false, advertised, credentials, interpreter)) {
                            try { monitor(bridge, session, profile, hostname, advertised, credentials != null, storage); }
                            finally {
                                // Clearing control waits for a credential request on this exact RPC port.
                                update(stopped ? "stopping" : "starting", null, null, null, null, null);
                                bridge.pause();
                            }
                        }
                    }
                }
            } catch (IllegalArgumentException failure) {
                message = failure.getMessage();
            } catch (IOException | RuntimeException failure) {
                message = "EasyTier 本机组网启动或连接失败。";
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                message = "EasyTier 本机组网已中断。";
            } finally {
                synchronized (this) {
                    ingress = null;
                    update(stopped || message == null ? "stopped" : "error", null, null, null, stopped ? null : message, null);
                }
            }
        }

        void monitor(EasyTierSeedIngress bridge, EasyTierLocalCore.Session session, Map<String, Object> profile, String hostname,
                     Integer advertised, boolean credentialMode, WorkerRoot storage) throws IOException, InterruptedException {
            String address = profile.get("virtual_ip").toString().split("/", 2)[0];
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
            while (!stopped) {
                storage.checked();
                if (!processes.alive(session.identity)) throw new IllegalArgumentException("EasyTier 组件已退出，请检查本机组网配置后重试。");
                if ((advertised != null) != bridge.ready()) return;
                Object report = null;
                try { report = processes.rpc(session.cli, session.rpc, List.of("route")); }
                catch (IOException | ExecutionException ignored) { }
                var args = new LinkedHashMap<String, Object>();
                args.put("routes", report);
                args.put("hostname", hostname);
                args.put("subnet", profile.get("ipv4_subnet"));
                args.put("expected", address);
                args.put("expired", System.nanoTime() >= deadline);
                var view = (Map<?, ?>) routes.handle("overlay.host_state", args);
                synchronized (this) {
                    if (stopped) return;
                    if ("online".equals(view.get("state"))) {
                        if (advertised != null) bridge.enable();
                        update("online", address, advertised, view.get("peers"), null, credentialMode ? session : null);
                        deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
                    } else {
                        bridge.pause();
                        update("starting", null, null, null, null, null);
                        if (view.containsKey("error")) throw new IllegalArgumentException((String) view.get("error"));
                    }
                    wait(TimeUnit.SECONDS.toMillis(((Number) view.get("interval")).longValue()));
                }
            }
        }

        synchronized Object credential(List<String> command) {
            if (stopped || control == null || !state.equals("online")) throw requireCredentialHost();
            if (!processes.alive(control.identity)) throw new IllegalArgumentException("EasyTier 组网已关闭。");
            try {
                return processes.rpc(control.cli, control.rpc, command);
            } catch (IOException | ExecutionException error) {
                throw new IllegalArgumentException("无法完成本机 EasyTier 凭据操作。");
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new IllegalArgumentException("无法完成本机 EasyTier 凭据操作。");
            }
        }
    }
}
