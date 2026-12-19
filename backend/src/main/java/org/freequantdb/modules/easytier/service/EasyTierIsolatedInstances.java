package org.freequantdb.modules.easytier.service;

import org.freequantdb.infrastructure.network.NetworkProfiles;
import org.freequantdb.common.SdkOperation;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.jna.Library;
import com.sun.jna.Native;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/** Owns the privileged Linux CLI lifecycle, with a separately supervised unprivileged BT child. */
@Service
public final class EasyTierIsolatedInstances {
    private final EasyTierNamespace namespaces;
    private final EasyTierProcess processes;
    private final EasyTierManagedNetworks profiles;
    private final EasyTierIsolatedFiles files;
    private final ObjectMapper mapper;
    private final Map<String, Instance> instances = new ConcurrentHashMap<>();

    EasyTierIsolatedInstances(EasyTierNamespace namespaces, EasyTierProcess processes, EasyTierManagedNetworks profiles,
                              EasyTierIsolatedFiles files, ObjectMapper mapper) {
        this.namespaces = namespaces;
        this.processes = processes;
        this.profiles = profiles;
        this.files = files;
        this.mapper = mapper;
    }

    @SdkOperation("easytier.instance_init")
    @SuppressWarnings("unchecked")
     public Object instanceInit(Map<String, Object> args) {
        return easyTierIsolatedInstances(Step.INSTANCE_INIT, args);
    }

    @SdkOperation("easytier.instance_config")
    @SuppressWarnings("unchecked")
     public Object instanceConfig(Map<String, Object> args) {
        return easyTierIsolatedInstances(Step.INSTANCE_CONFIG, args);
    }

    @SdkOperation("easytier.instance_peer")
    @SuppressWarnings("unchecked")
     public Object instancePeer(Map<String, Object> args) {
        return easyTierIsolatedInstances(Step.INSTANCE_PEER, args);
    }

    @SdkOperation("easytier.instance_database")
    @SuppressWarnings("unchecked")
     public Object instanceDatabase(Map<String, Object> args) {
        return easyTierIsolatedInstances(Step.INSTANCE_DATABASE, args);
    }

    @SdkOperation("easytier.instance_version")
    @SuppressWarnings("unchecked")
     public Object instanceVersion(Map<String, Object> args) {
        return easyTierIsolatedInstances(Step.INSTANCE_VERSION, args);
    }

    @SdkOperation("easytier.instance_start")
    @SuppressWarnings("unchecked")
     public Object instanceStart(Map<String, Object> args) {
        return easyTierIsolatedInstances(Step.INSTANCE_START, args);
    }

    @SdkOperation("easytier.instance_poll")
    @SuppressWarnings("unchecked")
     public Object instancePoll(Map<String, Object> args) {
        return easyTierIsolatedInstances(Step.INSTANCE_POLL, args);
    }

    @SdkOperation("easytier.instance_close")
    @SuppressWarnings("unchecked")
     public Object instanceClose(Map<String, Object> args) {
        return easyTierIsolatedInstances(Step.INSTANCE_CLOSE, args);
    }

    private enum Step {
        INSTANCE_INIT, INSTANCE_CONFIG, INSTANCE_PEER, INSTANCE_DATABASE,
        INSTANCE_VERSION, INSTANCE_START, INSTANCE_POLL, INSTANCE_CLOSE
    }

    @SuppressWarnings("unchecked")
     private Object easyTierIsolatedInstances(Step operation, Map<String, Object> args) {
        try {
            return switch (operation) {
                case INSTANCE_INIT -> EasyTierIsolatedFiles.initialize(EasyTierProcess.path(args.get("directory"))).toString();
                case INSTANCE_PEER -> files.peer(EasyTierProcess.path(args.get("path")), (String) args.get("subnet"), (String) args.get("local"));
                case INSTANCE_CONFIG -> files.config((Map<String, Object>) args.get("profile"), (String) args.get("interface"),
                        (String) args.get("hostname"), args.get("database"), args.get("dhcp"));
                case INSTANCE_DATABASE -> EasyTierIsolatedFiles.database(EasyTierProcess.path(args.get("directory")),
                        EasyTierProcess.path(args.get("path")), EasyTierProcess.path(args.get("instance")), (int) args.get("uid")).toString();
                case INSTANCE_VERSION -> { EasyTierIsolatedFiles.version(EasyTierProcess.path(args.get("binary"))); yield true; }
                case INSTANCE_START -> start(args);
                case INSTANCE_POLL -> {
                    var instance = instances.get(args.get("id"));
                    if (instance == null) throw new IllegalArgumentException("Unknown isolated EasyTier instance");
                    yield instance.poll();
                }
                case INSTANCE_CLOSE -> {
                    var instance = instances.remove(args.get("id"));
                    if (instance != null) instance.close();
                    yield true;
                }
                default -> throw new IllegalArgumentException("Unknown isolated EasyTier operation");
            };
        } catch (IOException error) {
            throw new IllegalArgumentException("EasyTier isolated instance file operation failed: " + error.getMessage(), error);
        }
    }

    @PreDestroy void close() {
        instances.values().forEach(Instance::close);
        instances.clear();
    }

    private String start(Map<String, Object> args) {
        if (!System.getProperty("os.name").equalsIgnoreCase("linux") || EasyTierPrivateFiles.Linux.INSTANCE.geteuid() != 0)
            throw new IllegalArgumentException("Use a Linux administrator to launch the dedicated EasyTier namespace");
        String id = UUID.randomUUID().toString();
        var instance = new Instance(args);
        instances.put(id, instance);
        instance.thread.start();
        return id;
    }

    @com.sun.jna.Structure.FieldOrder({"name", "password", "uid", "gid", "gecos", "home", "shell"})
    public static final class PasswordEntry extends com.sun.jna.Structure {
        public com.sun.jna.Pointer name, password, gecos, home, shell;
        public int uid, gid;
    }

    public interface Accounts extends Library {
        Accounts LIB = Native.load("c", Accounts.class);
        int getpwnam_r(String name, PasswordEntry entry, com.sun.jna.Memory buffer, com.sun.jna.NativeLong size,
                       com.sun.jna.ptr.PointerByReference result);
        int getpwuid_r(int uid, PasswordEntry entry, com.sun.jna.Memory buffer, com.sun.jna.NativeLong size,
                       com.sun.jna.ptr.PointerByReference result);
    }

    record Account(int uid, int gid, String home) {
        static Account get(Object requested) throws IOException {
            String name = (String) requested;
            if (name != null && (name.isBlank() || name.indexOf(0) >= 0)) throw new IllegalArgumentException("Invalid EasyTier worker account");
            var entry = new PasswordEntry();
            var result = new com.sun.jna.ptr.PointerByReference();
            for (int size = 4096; size <= 1024 * 1024; size *= 2) {
                try (var buffer = new com.sun.jna.Memory(size)) {
                    var count = new com.sun.jna.NativeLong(size);
                    int code = name == null
                            ? Accounts.LIB.getpwuid_r(Integer.parseUnsignedInt(System.getenv().getOrDefault("SUDO_UID", "0")), entry, buffer, count, result)
                            : Accounts.LIB.getpwnam_r(name, entry, buffer, count, result);
                    if (code == 34) continue; // ERANGE, retry NSS lookup with a larger scratch buffer.
                    if (code != 0 || result.getValue() == null) throw new IOException("Unknown EasyTier worker account");
                    if (entry.uid == 0) throw new IllegalArgumentException("Supply --worker-user with an unprivileged local account");
                    return new Account(entry.uid, entry.gid, entry.home.getString(0));
                }
            }
            throw new IOException("Linux account entry exceeds the size limit");
        }
    }

    public interface Locks extends Library {
        Locks LIB = Native.load("c", Locks.class);
        int open(String path, int flags, int mode);
        int flock(int descriptor, int operation);
    }

    /** BSD flock interoperates with existing Linux filelock clients. */
    private record CredentialLock(int fd) implements AutoCloseable {
        static CredentialLock acquire(Path database) throws IOException {
            Path lock = database.resolveSibling(database.getFileName().toString().replace(".json", ".lock"));
            String arch = System.getProperty("os.arch");
            int noFollow = arch.equals("aarch64") || arch.equals("arm64") ? 0100000 : 0400000;
            int fd = Locks.LIB.open(lock.toString(), noFollow | 0100 | 02 | 02000000, 0600);
            if (fd < 0) throw new IOException("Could not open the EasyTier credential lock");
            try {
                var attributes = Files.readAttributes(Path.of("/proc/self/fd", Integer.toString(fd)), "unix:mode,uid");
                int mode = (int) attributes.get("mode");
                if ((mode & 0170077) != 0100000 || (int) attributes.get("uid") != EasyTierPrivateFiles.Linux.INSTANCE.geteuid())
                    throw new IOException("Invalid EasyTier credential lock");
                if (Locks.LIB.flock(fd, 2 | 4) != 0) throw new IllegalArgumentException("此 EasyTier 凭据库正在使用。");
                return new CredentialLock(fd);
            } catch (IOException | RuntimeException error) {
                EasyTierPrivateFiles.Linux.INSTANCE.close(fd);
                throw error;
            }
        }
        @Override public void close() { EasyTierPrivateFiles.Linux.INSTANCE.close(fd); }
    }

    private final class Instance {
        final Map<String, Object> args;
        final Thread thread;
        final ArrayDeque<String> events = new ArrayDeque<>();
        volatile boolean closing;
        boolean done;
        String error;
        Path state;
        String network;
        String core;

        Instance(Map<String, Object> args) {
            this.args = args;
            thread = new Thread(this::run, "fqdb-easytier-isolated");
            thread.setDaemon(true);
        }

        synchronized Object poll() {
            var out = new LinkedHashMap<String, Object>();
            out.put("done", done);
            out.put("events", new ArrayList<>(events));
            events.clear();
            if (error != null) out.put("error", error);
            return out;
        }

        synchronized void emit(String event) {
            if (events.size() == 128) events.removeFirst();
            events.addLast(event);
        }

        void run() {
            String failure = null;
            try {
                Account account = Account.get(args.get("user"));
                execute(account);
            } catch (IllegalArgumentException problem) {
                failure = problem.getMessage();
            } catch (IOException problem) {
                failure = "EasyTier isolated instance failed: " + problem.getMessage();
            } catch (InterruptedException problem) {
                if (!closing) failure = "EasyTier isolated instance was interrupted";
            } finally {
                synchronized (this) {
                    error = closing ? null : failure;
                    done = true;
                    notifyAll();
                }
            }
        }

        @SuppressWarnings("unchecked")
        void execute(Account user) throws IOException, InterruptedException {
            Path profilePath = EasyTierProcess.path(args.get("path"));
            var profile = (Map<String, Object>) profiles.execute(EasyTierManagedNetworks.Step.ISOLATED_LOAD, Map.of("path", profilePath.toString()));
            Path binary = EasyTierProcess.onPath("easytier-core");
            if (binary == null) throw new IllegalArgumentException("Missing easytier-core on PATH");
            boolean shared = profile.containsKey("public_config");
            Path cli = null;
            String subnet;
            String address;
            Object peer = null;
            Path db = null;
            if (shared) {
                cli = EasyTierProcess.onPath("easytier-cli");
                if (cli == null) throw new IllegalArgumentException("Missing easytier-cli on PATH for public BT discovery");
                subnet = (String) ((Map<?, ?>) profile.get("public_config")).get("ipv4_subnet");
                address = EasyTierIsolation.format(EasyTierIsolation.number(subnet.split("/", 2)[0]) + 1);
            } else {
                String ip = (String) profile.get("virtual_ip");
                address = ip.split("/", 2)[0];
                subnet = NetworkProfiles.subnetOfInterface(ip);
                if (profile.get("peer_file") instanceof String path) peer = files.peer(Path.of(path), subnet, address);
                if ("credential".equals(profile.get("auth_mode"))) {
                    EasyTierIsolatedFiles.version(binary);
                    if (peer == null) db = EasyTierIsolatedFiles.database(EasyTierIsolatedFiles.DATABASES, profilePath, Path.of((String) profile.get("instance_dir")), user.uid());
                }
            }

            try (var ignored = db == null ? null : CredentialLock.acquire(db)) {
                state = Files.createTempDirectory(Path.of("/run"), "fqdb-et-");
                try {
                    Files.setAttribute(state, "unix:gid", user.gid(), LinkOption.NOFOLLOW_LINKS);
                    Files.setPosixFilePermissions(state, PosixFilePermissions.fromString("rwxr-x---"));
                    network = (String) namespaces.execute(EasyTierNamespace.Step.NAMESPACE_START, Map.of("address", address, "state", state.toString())).get("id");
                    String hostname = shared ? "fqdb-join-" + UUID.randomUUID().toString().replace("-", "").substring(0, 16) : "fqdb";
                    if (shared) namespace(EasyTierNamespace.Step.NAMESPACE_TUN, Map.of());
                    String assigned = launch(binary, profile, subnet, shared, hostname, db);
                    var options = new LinkedHashMap<String, Object>();
                    for (String key : List.of("instance_dir", "catalog", "package")) if (profile.containsKey(key)) options.put(key, profile.get(key));
                    var worker = namespace(EasyTierNamespace.Step.NAMESPACE_WORKER_START, Map.of("uid", user.uid(), "gid", user.gid(), "home", user.home(),
                            "interpreter", args.get("interpreter"), "core", core, "options", options, "public", shared));
                    if (shared) {
                        stopCore();
                        namespace(EasyTierNamespace.Step.NAMESPACE_FLUSH_TUN, Map.of());
                        var fixed = new LinkedHashMap<>(profile);
                        fixed.put("virtual_ip", assigned + "/" + subnet.split("/", 2)[1]);
                        launch(binary, fixed, subnet, false, "fqdb-bt-v1-" + worker.get("port"), null);
                    }
                    var enable = new LinkedHashMap<String, Object>();
                    enable.put("core", core);
                    enable.put("peer", peer);
                    emit(mapper.writeValueAsString(namespace(EasyTierNamespace.Step.NAMESPACE_WORKER_ENABLE, enable)));
                    if (shared) namespace(EasyTierNamespace.Step.NAMESPACE_SWARM, Map.of("cli", cli.toString(), "subnet", subnet, "hostname", hostname));
                    while (!closing) {
                        var status = (Map<?, ?>) namespaces.namespaceWorkerGet(Map.of("id", network));
                        ((List<?>) status.get("events")).forEach(line -> emit((String) line));
                        if (!Boolean.TRUE.equals(status.get("running")) || !processes.alive(core))
                            throw new IllegalArgumentException("BT worker or EasyTier process stopped");
                        namespaces.namespaceCheck(Map.of("id", network));
                        Thread.sleep(500);
                    }
                } finally {
                    Thread.interrupted();
                    try {
                        if (network != null) {
                            try { namespace(EasyTierNamespace.Step.NAMESPACE_WORKER_STOP, Map.of()); }
                            finally {
                                try { stopCore(); }
                                finally { namespace(EasyTierNamespace.Step.NAMESPACE_STOP, Map.of()); }
                            }
                        }
                    } finally {
                        if (Files.exists(state, LinkOption.NOFOLLOW_LINKS)) {
                            try (var walk = Files.walk(state)) {
                                for (Path path : walk.sorted(java.util.Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
                            }
                        }
                    }
                }
            }
        }

        private Map<String, Object> namespace(EasyTierNamespace.Step action, Map<String, Object> args) throws IOException, InterruptedException {
            var input = new LinkedHashMap<>(args);
            input.put("id", network);
            return namespaces.execute(action, input);
        }

        private String launch(Path binary, Map<String, Object> profile, String subnet, boolean dhcp, String hostname, Path db) throws IOException, InterruptedException {
            Path file = state.resolve(dhcp ? "core-dhcp.toml" : "core-fixed.toml");
            String toml = files.config(profile, EasyTierNamespace.TUN, hostname, db == null ? null : db.toString(), dhcp ? subnet : null);
            EasyTierPrivateFiles.write(file, toml.getBytes(StandardCharsets.UTF_8), true);
            var launched = processes.startIsolated(Map.of("namespace", network, "binary", binary.toString(), "config", file.toString(), "subnet", subnet));
            core = (String) launched.get("id");
            return (String) namespace(EasyTierNamespace.Step.NAMESPACE_WAIT_CORE, Map.of("pid", launched.get("pid"), "core", core, "subnet", subnet, "dhcp", dhcp)).get("address");
        }

        private void stopCore() {
            if (core != null) { processes.stop(Map.of("id", core)); core = null; }
        }

        void close() {
            if (thread.isAlive()) {
                closing = true;
                thread.interrupt();
                try { thread.join(30000); }
                catch (InterruptedException error) { Thread.currentThread().interrupt(); }
            }
        }
    }
}
