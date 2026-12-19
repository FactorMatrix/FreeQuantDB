package org.freequantdb.modules.easytier.service;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.common.SdkOperation;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import static org.freequantdb.modules.easytier.service.LinuxNamespaceCommands.matches;
import static org.freequantdb.modules.easytier.service.LinuxNamespaceCommands.natArguments;
import static org.freequantdb.modules.easytier.service.LinuxNamespaceCommands.readReady;
import static org.freequantdb.modules.easytier.service.LinuxNamespaceCommands.stamp;
import static org.freequantdb.modules.easytier.service.LinuxNamespaceCommands.terminate;

/** Own the privileged Linux namespace, its fail-closed NAT, and public swarm refresh. */
@Service
public final class EasyTierNamespace {
    private static final String TABLE = "fqdb_easytier";
    static final String TUN = "fqdbtun0";
    static final String REVOKE = "flush set inet " + TABLE + " bt\nflush set inet " + TABLE + " peer\n";
    private static final SecureRandom random = new SecureRandom();
    private final EasyTierIsolation policy;
    private final EasyTierRoutes routes;
    private final EasyTierProcess processes;
    private final ObjectMapper mapper;
    private final AsyncOperations jobs;
    private final ConcurrentHashMap<String, Network> networks = new ConcurrentHashMap<>();
    private final ExecutorService operations = Executors.newFixedThreadPool(2);
    private final ScheduledExecutorService observations = Executors.newScheduledThreadPool(2);

    public EasyTierNamespace(EasyTierIsolation policy, EasyTierRoutes routes, EasyTierProcess processes,
                             ObjectMapper mapper, AsyncOperations jobs) {
        this.policy = policy;
        this.routes = routes;
        this.processes = processes;
        this.mapper = mapper;
        this.jobs = jobs;
    }

    @SdkOperation("easytier.namespace_start")
    public Object namespaceStart(Map<String, Object> args) {
        return easyTierNamespace(Step.NAMESPACE_START, args);
    }

    @SdkOperation("easytier.namespace_stop")
    public Object namespaceStop(Map<String, Object> args) {
        return easyTierNamespace(Step.NAMESPACE_STOP, args);
    }

    @SdkOperation("easytier.namespace_check")
    public Object namespaceCheck(Map<String, Object> args) {
        return easyTierNamespace(Step.NAMESPACE_CHECK, args);
    }

    @SdkOperation("easytier.namespace_wait_core")
    public Object namespaceWaitCore(Map<String, Object> args) {
        return easyTierNamespace(Step.NAMESPACE_WAIT_CORE, args);
    }

    @SdkOperation("easytier.namespace_tun")
    public Object namespaceTun(Map<String, Object> args) {
        return easyTierNamespace(Step.NAMESPACE_TUN, args);
    }

    @SdkOperation("easytier.namespace_flush_tun")
    public Object namespaceFlushTun(Map<String, Object> args) {
        return easyTierNamespace(Step.NAMESPACE_FLUSH_TUN, args);
    }

    @SdkOperation("easytier.namespace_swarm")
    public Object namespaceSwarm(Map<String, Object> args) {
        return easyTierNamespace(Step.NAMESPACE_SWARM, args);
    }

    @SdkOperation("easytier.namespace_worker_start")
    public Object namespaceWorkerStart(Map<String, Object> args) {
        return easyTierNamespace(Step.NAMESPACE_WORKER_START, args);
    }

    @SdkOperation("easytier.namespace_worker_enable")
    public Object namespaceWorkerEnable(Map<String, Object> args) {
        return easyTierNamespace(Step.NAMESPACE_WORKER_ENABLE, args);
    }

    @SdkOperation("easytier.namespace_worker_get")
    public Object namespaceWorkerGet(Map<String, Object> args) {
        return easyTierNamespace(Step.NAMESPACE_WORKER_GET, args);
    }

    @SdkOperation("easytier.namespace_worker_stop")
    public Object namespaceWorkerStop(Map<String, Object> args) {
        return easyTierNamespace(Step.NAMESPACE_WORKER_STOP, args);
    }

    enum Step {
        NAMESPACE_START, NAMESPACE_STOP, NAMESPACE_CHECK, NAMESPACE_WAIT_CORE,
        NAMESPACE_TUN, NAMESPACE_FLUSH_TUN, NAMESPACE_SWARM, NAMESPACE_WORKER_START,
        NAMESPACE_WORKER_ENABLE, NAMESPACE_WORKER_GET, NAMESPACE_WORKER_STOP
    }

    private Object easyTierNamespace(Step operation, Map<String, Object> args) {
        if (operation == Step.NAMESPACE_CHECK) {
            network(args).check();
            return true;
        }
        if (operation == Step.NAMESPACE_WORKER_GET) return network(args).workerStatus();
        return jobs.submit(operations, () -> {
            try {
                return execute(operation, args);
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new IllegalArgumentException("EasyTier isolated network operation was interrupted");
            } catch (IOException error) {
                throw new IllegalArgumentException("EasyTier isolated network operation failed: " + error.getMessage());
            }
        });
    }

    Map<String, Object> execute(Step operation, Map<String, Object> args) throws IOException, InterruptedException {
        if (operation == Step.NAMESPACE_START) return start(args);
        if (operation == Step.NAMESPACE_STOP) {
            Network old = networks.remove(args.get("id"));
            if (old != null) old.close();
            return Map.of();
        }
        Network network = network(args);
        switch (operation) {
            case NAMESPACE_WAIT_CORE -> {
                return Map.of("address", network.waitCore((String) args.get("core"), Math.toIntExact(((Number) args.get("pid")).longValue()),
                        EasyTierProcess.subnet(args.get("subnet")), Boolean.TRUE.equals(args.get("dhcp"))));
            }
            case NAMESPACE_TUN -> network.inside(5, "ip", "tuntap", "add", "dev", TUN, "mode", "tun");
            case NAMESPACE_FLUSH_TUN -> network.inside(5, "ip", "-4", "address", "flush", "dev", TUN);
            case NAMESPACE_SWARM -> network.startSwarm(EasyTierProcess.path(args.get("cli")),
                    EasyTierProcess.subnet(args.get("subnet")), (String) args.get("hostname"));
            case NAMESPACE_WORKER_START -> { return network.startWorker(args); }
            case NAMESPACE_WORKER_ENABLE -> { return network.enableWorker(args); }
            case NAMESPACE_WORKER_STOP -> network.stopWorker();
            default -> throw new IllegalArgumentException("Unknown EasyTier isolated network operation");
        }
        return Map.of();
    }

    private Network network(Map<String, Object> args) {
        if (!(args.get("id") instanceof String id) || !networks.containsKey(id)) {
            throw new IllegalArgumentException("Unknown EasyTier network namespace");
        }
        Network network = networks.get(id);
        if (network == null) throw new IllegalArgumentException("Unknown EasyTier network namespace");
        return network;
    }

    private Map<String, Object> start(Map<String, Object> args) throws IOException, InterruptedException {
        if (!"Linux".equals(System.getProperty("os.name")) || EasyTierPrivateFiles.Linux.INSTANCE.geteuid() != 0) {
            throw new IllegalArgumentException("Creating an isolated EasyTier network requires Linux network administrator privileges");
        }
        String address = (String) policy.isolationAddress(Map.of("address", args.get("address")));
        Path state = EasyTierProcess.path(args.get("state"));
        if (!Path.of("/run").equals(state.getParent()) || !state.getFileName().toString().matches("fqdb-et-[a-zA-Z0-9_-]+")) {
            throw new IllegalArgumentException("Invalid EasyTier runtime directory");
        }
        var tools = new LinkedHashMap<String, String>();
        for (String binary : List.of("ip", "ss", "nft", "slirp4netns", "sysctl", "unshare", "nsenter", "setsid", "setpriv")) {
            Path path = EasyTierProcess.onPath(binary);
            if (path == null) throw new IllegalArgumentException("Missing EasyTier isolation dependency: " + binary);
            tools.put(binary, path.toString());
        }
        String name = "fqdb-et-" + HexFormat.of().formatHex(random.generateSeed(8));
        Network network = new Network(name, address, state, tools, LinuxNamespaceCommands::command);
        try {
            network.start();
            networks.put(name, network);
            return Map.of("id", name, "address", address);
        } catch (IOException | RuntimeException | InterruptedException problem) {
            try {
                network.close();
            } catch (IOException | InterruptedException cleanup) {
                problem.addSuppressed(cleanup);
            }
            throw problem;
        }
    }

    @PreDestroy
    void close() {
        observations.shutdownNow();
        operations.shutdownNow();
        for (String name : networks.keySet()) {
            Network network = networks.remove(name);
            if (network == null) continue;
            try {
                network.close();
            } catch (IOException | InterruptedException error) {
                if (error instanceof InterruptedException) Thread.currentThread().interrupt();
                // Dedicated helper pipes also close on JVM exit, even after a forced stop.
            }
        }
    }

    @FunctionalInterface
    interface Commands {
        String run(List<String> args, String input, int seconds) throws IOException, InterruptedException;
    }

    final class Network {
        final String name;
        final Path state;
        final Map<String, String> tools;
        final Commands commands;
        volatile Process nat;
        volatile Process reaper;
        volatile EasyTierBtWorkerPipe worker;
        volatile String fault;
        volatile boolean closing;
        String address;
        List<?> exclusions;
        ScheduledFuture<?> swarm;
        List<?> allowedPeers = List.of();
        Path resolver;
        Path namespace;
        String namespaceStamp;
        String resolverStamp;
        String stateStamp;
        boolean created;
        boolean reaperReady;

        Network(String name, String address, Path state, Map<String, String> tools, Commands commands) {
            this.name = name;
            this.address = address;
            this.state = state;
            this.tools = tools;
            this.commands = commands;
        }

        void start() throws IOException, InterruptedException {
            Object observed = mapper.readValue(commands.run(
                    List.of(tools.get("ip"), "-j", "-4", "route", "show", "scope", "link"), null, 10), Object.class);
            exclusions = (List<?>) policy.isolationExclusions(Map.of("routes", observed));
            commands.run(List.of(tools.get("ip"), "netns", "add", name), null, 10);
            created = true;
            namespace = Path.of("/run/netns", name);
            namespaceStamp = stamp(namespace);
            stateStamp = stamp(state);
            resolver = Path.of("/etc/netns", name);
            Files.createDirectories(resolver.getParent());
            Files.createDirectory(resolver, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
            resolverStamp = stamp(resolver);
            reaper = EasyTierCrashReaper.launch(tools, name, namespaceStamp, resolverStamp, state, stateStamp);
            readReady(reaper, "Could not register EasyTier crash cleanup");
            reaperReady = true;
            Files.writeString(resolver.resolve("resolv.conf"), "nameserver 10.0.2.3\n", StandardCharsets.US_ASCII,
                    java.nio.file.StandardOpenOption.CREATE_NEW);
            inside(10, "unshare", "--mount", "--propagation", "private", "--mount-proc", "--",
                    tools.get("sysctl"), "-qw", "net.ipv4.ip_forward=0");
            if (!inside(10, "sysctl", "-n", "net.ipv4.ip_forward").strip().equals("0")) {
                throw new IOException("Could not disable IPv4 forwarding in the dedicated EasyTier namespace");
            }
            nft(rules(address));
            nat = new ProcessBuilder(natArguments(tools.get("unshare"), tools.get("slirp4netns"), namespace))
                    .redirectError(ProcessBuilder.Redirect.INHERIT).start();
            reaper.onExit().thenRun(() -> {
                if (!closing && nat != null) {
                    try {
                        nat.getOutputStream().close();
                    } catch (IOException failed) {
                        if (nat.isAlive()) nat.destroyForcibly();
                    }
                }
            });
            readReady(nat, "slirp4netns failed to initialize the isolated outbound network");
            check();
        }

        void check() {
            if (closing || fault != null) throw new IllegalArgumentException(fault == null ? "The isolated EasyTier network stopped" : fault);
            if (reaper == null || !reaper.isAlive()) throw new IllegalArgumentException("The EasyTier crash cleanup process stopped");
            if (nat == null || !nat.isAlive()) throw new IllegalArgumentException("The isolated EasyTier underlay has stopped");
        }

        String inside(int seconds, String tool, String... args) throws IOException, InterruptedException {
            var cmd = new ArrayList<>(List.of(tools.getOrDefault("ip", "ip"), "netns", "exec", name, tools.getOrDefault(tool, tool)));
            cmd.addAll(List.of(args));
            return commands.run(cmd, null, seconds);
        }

        void nft(String rules) throws IOException, InterruptedException {
            commands.run(List.of(tools.getOrDefault("ip", "ip"), "netns", "exec", name,
                    tools.getOrDefault("nft", "nft"), "-f", "-"), rules, 10);
        }

        String rules(String ip) {
            return (String) policy.isolationRules(Map.of("address", ip, "excluded", exclusions));
        }

        synchronized void revoke() throws IOException, InterruptedException {
            if (swarm != null) swarm.cancel(false);
            try {
                nft(REVOKE);
            } catch (IOException | InterruptedException | RuntimeException failure) {
                terminate(nat, 3);
                throw failure;
            }
        }

        synchronized void allowPeers(Object peers) throws IOException, InterruptedException {
            try {
                check();
                nft((String) policy.isolationPeers(Map.of("peers", peers)));
            } catch (IOException | InterruptedException | RuntimeException failure) {
                revoke();
                throw failure;
            }
        }

        synchronized void allowPort(int port, Object owner) throws IOException, InterruptedException {
            try {
                check();
                Object devices = mapper.readValue(inside(10, "ip", "-j", "-4", "address", "show", "dev", TUN), Object.class);
                var observed = new LinkedHashMap<String, Object>();
                observed.put("devices", devices);
                observed.put("listing", inside(10, "ss", "-4Hlnpt"));
                observed.put("address", address);
                observed.put("port", port);
                observed.put("owner", owner);
                policy.isolationConfirmListener(observed);
                nft((String) policy.isolationPort(Map.of("port", port)));
                Object objects = mapper.readTree(inside(10, "nft", "-n", "-j", "list", "table", "inet", TABLE)).get("nftables");
                policy.isolationConfirmPolicy(Map.of("objects", mapper.convertValue(objects, List.class), "port", port));
            } catch (IOException | InterruptedException | RuntimeException failure) {
                revoke();
                throw failure;
            }
        }

        synchronized String waitCore(String core, int pid, String subnet, boolean dhcp) throws IOException, InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(35);
            for (;;) {
                check();
                if (!processes.alive(core)) throw new IllegalArgumentException("EasyTier exited before configuring the tunnel");
                var rows = mapper.readTree(inside(5, "ip", "-j", "-4", "addr", "show"));
                var addresses = new ArrayList<String>();
                for (var device : rows) {
                    if (!TUN.equals(device.path("ifname").textValue())) continue;
                    for (var ip : device.path("addr_info")) {
                        if (ip.path("local").isTextual()) addresses.add(ip.get("local").textValue());
                    }
                }
                if (dhcp && !addresses.isEmpty()) {
                    String leased = addresses.get(0);
                    if (!insideSubnet(leased, subnet)) {
                        throw new IllegalArgumentException("EasyTier obtained an IPv4 address outside the configured public network");
                    }
                    String checked = (String) policy.isolationAddress(Map.of("address", leased));
                    nft("delete table inet " + TABLE + "\n" + rules(checked));
                    address = checked;
                }
                if (addresses.contains(address)) {
                    confirmRpc(pid);
                    return address;
                }
                if (System.nanoTime() >= deadline) throw new IllegalArgumentException("EasyTier did not configure the requested virtual address");
                Thread.sleep(200);
            }
        }

        private void confirmRpc(int pid) throws IOException, InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            for (;;) {
                check();
                String listing = inside(3, "ss", "-Hlnpt", "sport = :15888");
                if (Boolean.TRUE.equals(policy.isolationConfirmRpc(Map.of("listing", listing, "port", 15888, "owner", pid)))) return;
                if (System.nanoTime() >= deadline) throw new IllegalArgumentException("No loopback management listener from the EasyTier core");
                Thread.sleep(100);
            }
        }

        synchronized void startSwarm(Path cli, String subnet, String hostname) {
            check();
            if (swarm != null || worker == null || hostname == null || !hostname.matches("fqdb-join-[0-9a-f]{16}")) {
                throw new IllegalArgumentException("Invalid isolated EasyTier swarm");
            }
            swarm = observations.scheduleWithFixedDelay(() -> sample(cli, subnet, hostname), 0, 5, TimeUnit.SECONDS);
        }

        synchronized Map<String, Object> startWorker(Map<String, Object> args) throws IOException, InterruptedException {
            check();
            if (worker != null || !(args.get("uid") instanceof Integer uid) || uid <= 0
                    || !(args.get("gid") instanceof Integer gid) || gid < 0
                    || !(args.get("options") instanceof Map<?, ?> options)
                    || !Set.of("instance_dir", "catalog", "package").containsAll(options.keySet())) {
                throw new IllegalArgumentException("Supply an unprivileged local EasyTier worker account");
            }
            final Path home = EasyTierProcess.path(args.get("home"));
            Path executable = Path.of(System.getProperty("java.home"),"bin","java");
            Path archive = Path.of(System.getProperty("java.class.path")).toAbsolutePath();
            if (!Files.isRegularFile(archive)) throw new IOException("An installed Java core is required");
            if (!matches(state, stateStamp)) throw new IOException("EasyTier worker directory changed");
            var privateOptions = new LinkedHashMap<String, Object>();
            for (var option : options.entrySet()) {
                if (!(option.getValue() instanceof String value)) throw new IllegalArgumentException("Invalid EasyTier worker option");
                privateOptions.put((String) option.getKey(), value);
            }
            privateOptions.put("virtual_ip", address);
            if (Boolean.TRUE.equals(args.get("public"))) privateOptions.put("public", true);
            var command = new ProcessBuilder(tools.get("ip"), "netns", "exec", name, tools.get("setpriv"),
                    "--reuid=" + uid, "--regid=" + gid, "--clear-groups", "--no-new-privs",
                    executable.toString(), "-jar", archive.toString(), "overlay-worker", mapper.writeValueAsString(privateOptions));
            command.environment().put("HOME", home.toString());
            command.environment().keySet().retainAll(Set.of("HOME","PATH","LANG"));
            command.redirectError(ProcessBuilder.Redirect.INHERIT);
            EasyTierBtWorkerPipe launched = new EasyTierBtWorkerPipe(command.start(), gid, mapper);
            worker = launched;
            try {
                launched.ready();
                confirmWorker(launched, args.get("core"));
                allowPort(launched.port, launched.listenerPid);
                launched.armedCore = (String) args.get("core");
                return Map.of("port", launched.port);
            } catch (IOException | InterruptedException | RuntimeException unexpected) {
                try { stopWorker(); }
                catch (IOException | InterruptedException cleanup) { unexpected.addSuppressed(cleanup); }
                throw unexpected;
            }
        }

        synchronized Map<String, Object> enableWorker(Map<String, Object> args) throws IOException, InterruptedException {
            EasyTierBtWorkerPipe running = worker;
            confirmWorker(running, args.get("core"));
            if (!running.armedCore.equals(args.get("core"))) {
                allowPort(running.port, running.listenerPid);
                running.armedCore = (String) args.get("core");
            }
            Object peer = args.get("peer");
            if (peer != null) {
                if (!(peer instanceof Map<?, ?> record) || !record.keySet().equals(Set.of("ip", "port"))) {
                    throw new IllegalArgumentException("Invalid EasyTier configured peer");
                }
                allowPeers(List.of(List.of(record.get("ip"), record.get("port"))));
            }
            running.authorize(peer);
            var endpoint = Map.<String, Object>of("ip", address, "port", running.port);
            publish("node.json", endpoint, running.gid);
            return Map.of("namespace", name, "ip", address, "port", running.port,
                    "node_file", state.resolve("node.json").toString());
        }

        private void confirmWorker(EasyTierBtWorkerPipe running, Object core) {
            if (running == null || !address.equals(running.ip) || !(core instanceof String id)
                    || !processes.alive(id) || !running.ownsListener()) {
                throw new IllegalArgumentException("EasyTier endpoint or process changed during startup");
            }
        }

        Map<String, Object> workerStatus() {
            EasyTierBtWorkerPipe running = worker;
            if (running == null) return Map.of("running", false, "events", List.of());
            return Map.of("running", running.hasWork(), "events", running.events());
        }

        synchronized void stopWorker() throws IOException, InterruptedException {
            EasyTierBtWorkerPipe old = worker;
            if (old == null) return;
            worker = null;
            try {
                revoke();
            } finally {
                try {
                    if (matches(state, stateStamp)) Files.deleteIfExists(state.resolve("node.json"));
                } finally {
                    old.close();
                }
            }
        }

        private synchronized void sample(Path cli, String subnet, String hostname) {
            if (closing) return;
            try {
                check();
                Object observed;
                try {
                    observed = mapper.readValue(inside(3, cli.toString(), "-p", "127.0.0.1:15888", "-o", "json", "route"), Object.class);
                } catch (IOException unavailable) {
                    observed = List.of();
                }
                var facts = new LinkedHashMap<String, Object>();
                facts.put("routes", observed);
                facts.put("subnet", subnet);
                facts.put("local", address);
                facts.put("hostname", hostname);
                List<?> peers = (List<?>) routes.overlayEndpoints(facts);
                var added = peers.stream().filter(endpoint -> !allowedPeers.contains(endpoint)).toList();
                var removed = allowedPeers.stream().filter(endpoint -> !peers.contains(endpoint)).toList();
                if (added.isEmpty() && removed.isEmpty()) return;
                allowPeers(peers);
                worker.send(Map.of("add", added, "remove", removed));
                allowedPeers = peers;
            } catch (IOException | InterruptedException | RuntimeException error) {
                fault = error instanceof IllegalArgumentException ? error.getMessage() : "Could not update isolated EasyTier peers";
                try {
                    revoke();
                } catch (IOException | InterruptedException | RuntimeException ignored) {
                    // Revoke synchronously disconnects NAT when rules cannot be changed.
                }
                if (error instanceof InterruptedException) Thread.currentThread().interrupt();
                if (swarm != null) swarm.cancel(false);
            }
        }

        private void publish(String name, Object value, int gid) throws IOException {
            if (!matches(state, stateStamp)) throw new IOException("EasyTier worker directory changed");
            Path staging = Files.createTempFile(state, "easytier-", ".tmp");
            try {
                Files.write(staging, mapper.writeValueAsBytes(value));
                Files.setAttribute(staging, "unix:gid", gid);
                Files.setPosixFilePermissions(staging, PosixFilePermissions.fromString("rw-r-----"));
                Files.move(staging, state.resolve(name), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } finally {
                Files.deleteIfExists(staging);
            }
        }

        synchronized void close() throws IOException, InterruptedException {
            if (closing) return;
            closing = true;
            if (swarm != null) swarm.cancel(true);
            try {
                if (worker != null) stopWorker();
                else if (created && nat != null && nat.isAlive()) revoke();
            } finally {
                try {
                    if (nat != null) {
                        try {
                            nat.getOutputStream().close();
                        } finally {
                            terminate(nat, 3);
                        }
                    }
                } finally {
                    finishCleanup();
                }
            }
        }

        void finishCleanup() throws IOException, InterruptedException {
            if (reaper != null) {
                reaper.getOutputStream().close();
                if (reaper.waitFor(18, TimeUnit.SECONDS) && reaper.exitValue() == 0 && reaperReady) return;
            }
            // The independent helper may not have been armed. Only remove objects
            // whose names still identify this invocation's files.
            if (created && matches(namespace, namespaceStamp)) {
                commands.run(List.of(tools.get("ip"), "netns", "del", name), null, 10);
            }
            if (matches(resolver, resolverStamp)) {
                Files.deleteIfExists(resolver.resolve("resolv.conf"));
                Files.deleteIfExists(resolver);
            }
            if (reaperReady) throw new IOException("EasyTier crash cleanup failed");
        }
    }

    static boolean insideSubnet(String address, String subnet) {
        String[] parts = subnet.split("/");
        long width = 1L << (32 - Integer.parseInt(parts[1]));
        long start = EasyTierIsolation.number(parts[0]) & -width;
        long ip = EasyTierIsolation.number(address);
        return ip > start && ip < start + width - 1;
    }

}
