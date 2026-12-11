package org.freequantdb.core.network.easytier;

import jakarta.annotation.PreDestroy;
import org.freequantdb.core.management.EasyTierRoutes;
import org.freequantdb.core.management.ManagementDomain;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Path;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Refresh each joined client's observed routes and permitted BT forwards off the management pool. */
@Service
public class EasyTierClientRoutes implements ManagementDomain {
    private final EasyTierProcess processes;
    private final EasyTierRoutes routes;
    private final EasyTierForwarders forwarding;
    private final ConcurrentHashMap<String, Client> clients = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2, task -> {
        var worker = new Thread(task, "fqdb-easytier-routes");
        worker.setDaemon(true);
        return worker;
    });

    public EasyTierClientRoutes(EasyTierProcess processes, EasyTierRoutes routes, EasyTierForwarders forwarding) {
        this.processes = processes;
        this.routes = routes;
        this.forwarding = forwarding;
    }

    @Override
    public Set<String> operations() {
        return Set.of("easytier.client_routes_start", "easytier.client_routes_get", "easytier.client_routes_stop");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "easytier.client_routes_start" -> start(args);
            case "easytier.client_routes_get" -> get(args);
            case "easytier.client_routes_stop" -> close(args.get("id"));
            default -> throw new IllegalArgumentException("Unknown EasyTier client discovery operation");
        };
    }

    private String start(Map<String, Object> args) {
        if (!(args.get("core") instanceof String core) || !processes.alive(core)
                || !(args.get("hostname") instanceof String hostname) || hostname.isBlank()) {
            throw new IllegalArgumentException("EasyTier 组件已退出，请重试。");
        }
        var client = new Client(core, EasyTierProcess.path(args.get("cli")), EasyTierProcess.port(args.get("rpc")),
                EasyTierProcess.port(args.get("proxy")), hostname, EasyTierProcess.subnet(args.get("subnet")),
                args.get("peer_endpoint"));
        String identity = UUID.randomUUID().toString();
        clients.put(identity, client);
        scheduler.execute(client::tick);
        return identity;
    }

    private Map<String, Object> get(Map<String, Object> args) {
        var client = clients.get(args.get("id"));
        if (client == null) return Map.of("error", "EasyTier 组件已退出，请重试。");
        return client.last;
    }

    private boolean close(Object identity) {
        Client client = clients.remove(identity);
        if (client == null) return false;
        client.close();
        return true;
    }

    @PreDestroy void stop() {
        clients.keySet().forEach(this::close);
        scheduler.shutdownNow();
    }

    private final class Client {
        final String core;
        final Path cli;
        final String hostname;
        final String subnet;
        final Object peer;
        final int rpc;
        final int proxy;
        final EasyTierForwarders.Group forwards;
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
        volatile boolean closed;
        boolean joined;
        volatile Map<String, Object> last = Map.of("starting", true);

        Client(String core, Path cli, int rpc, int proxy, String hostname, String subnet, Object peer) {
            this.core = core;
            this.cli = cli;
            this.rpc = rpc;
            this.proxy = proxy;
            this.hostname = hostname;
            this.subnet = subnet;
            if (peer != null) EasyTierForwarders.endpoints(List.of(peer));
            this.peer = peer;
            forwards = forwarding.new Group(proxy);
        }

        void tick() {
            if (closed) return;
            try {
                if (!processes.alive(core)) throw new IllegalArgumentException("EasyTier 组件已退出，请重试。");
                Object routeSnapshot = null;
                try {
                    routeSnapshot = processes.rpc(cli, rpc, List.of("route"));
                } catch (IOException | ExecutionException ignored) {
                    // A starting or exiting core need not answer a route query.
                }
                if (closed) return;
                var args = new LinkedHashMap<String, Object>();
                args.put("routes", routeSnapshot);
                args.put("hostname", hostname);
                args.put("subnet", subnet);
                Map<?, ?> observed = (Map<?, ?>) routes.handle("overlay.identity", args);
                Object local = observed.get("local");
                boolean listening = local != null && socksReady(proxy);
                args.put("local", local);
                args.put("listening", listening);
                args.put("has_peer", observed.get("has_peer"));
                args.put("joined", joined);
                args.put("expired", System.nanoTime() >= deadline);
                args.put("route_interval", 5);
                Map<?, ?> decision = (Map<?, ?>) routes.handle("overlay.state", args);
                if (closed) return;
                boolean connected = Boolean.TRUE.equals(decision.get("connected"));
                var next = new LinkedHashMap<String, Object>();
                next.put("connected", connected);
                next.put("waiting", decision.get("waiting"));
                next.put("starting", decision.get("starting"));
                next.put("virtual_ip", decision.get("virtual_ip"));
                next.put("observed_at", Instant.now().toString());
                if (connected) {
                    args.put("peer_endpoint", peer);
                    List<?> nodes = (List<?>) routes.handle("overlay.seeds", args);
                    var endpoints = nodes.stream().map(node -> {
                        Map<?, ?> fields = (Map<?, ?>) node;
                        return List.of(fields.get("ip"), fields.get("port"));
                    }).toList();
                    var applied = forwards.routes(EasyTierForwarders.endpoints(endpoints));
                    var active = (List<?>) applied.get("active");
                    next.put("forwards", applied.get("forwards"));
                    next.put("seed_nodes", nodes.stream().map(node -> {
                        Map<?, ?> fields = (Map<?, ?>) node;
                        var annotated = new LinkedHashMap<String, Object>();
                        fields.forEach((key, value) -> annotated.put(String.valueOf(key), value));
                        annotated.put("active", active.contains(List.of(fields.get("ip"), fields.get("port"))));
                        return annotated;
                    }).toList());
                    joined = true;
                } else {
                    forwards.routes(List.of());
                }
                last = next;
                if (!closed) scheduler.schedule(this::tick, (int) decision.get("interval"), TimeUnit.SECONDS);
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                close();
            } catch (IllegalArgumentException error) {
                last = Map.of("error", error.getMessage());
                close();
            } catch (IOException error) {
                last = Map.of("error", "EasyTier 启动或连接失败，请重试。");
                close();
            }
        }

        void close() {
            if (closed) return;
            closed = true;
            forwards.close();
        }
    }

    private static boolean socksReady(int port) {
        try (var socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", port), 1000);
            socket.setSoTimeout(1000);
            socket.getOutputStream().write(new byte[] {5, 1, 0});
            return socket.getInputStream().read() == 5 && socket.getInputStream().read() == 0;
        } catch (IOException ignored) {
            return false;
        }
    }
}
