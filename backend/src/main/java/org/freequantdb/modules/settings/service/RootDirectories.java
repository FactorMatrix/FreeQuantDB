package org.freequantdb.modules.settings.service;

import java.util.concurrent.CompletableFuture;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.network.NetworkManagement;
import org.freequantdb.infrastructure.network.PeerPolicy;
import org.freequantdb.infrastructure.sqlite.MountedStorage;
import org.freequantdb.infrastructure.sqlite.RootFileLock;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Choose a data root, verify its mount and initialize or change its canonical files. */
@Service
public final class RootDirectories {
    private static final Map<String, Object> LAYOUT = Map.of("schema_version", 3, "mode", "canonical");
    private static final List<String> INTERNAL = List.of("state", "staging", "imports", "logs");
    private static final LinkOption NO_FOLLOW = LinkOption.NOFOLLOW_LINKS;
    private static final boolean WINDOWS = System.getProperty("os.name").startsWith("Windows");
    private final RootSettings settings;
    private final ObjectMapper mapper;
    private final AsyncOperations jobs;
    private final PeerPolicy peers;
    private final NetworkManagement networks;

    RootDirectories(RootSettings settings, ObjectMapper mapper, AsyncOperations jobs, PeerPolicy peers, NetworkManagement networks) {
        this.settings = settings;
        this.mapper = mapper;
        this.jobs = jobs;
        this.peers = peers;
        this.networks = networks;
    }

    @SdkOperation("root.resolve")
    public Map<String, Object> rootResolve(Map<String, Object> args) {
        return Map.of("root",resolve(args).root().toString());
    }

    @SdkOperation("root.saved")
    public Map<String, Object> rootSaved(Map<String, Object> args) {
        var saved = registry((String)args.get("registry")).get("data_dir");
        return saved == null ? Map.of() : Map.of("root",saved);
    }

    @SdkOperation("root.open")
    public Map<String, Object> rootOpen(Map<String, Object> args) {
        return open(resolve(args),args);
    }

    @SdkOperation("root.check")
    public Map<String, Object> rootCheck(Map<String, Object> args) {
        return access(args, (root,state) -> {
            check(root,state);
            return state;
        });
    }

    @SdkOperation("root.ensure")
    public CompletableFuture<Map<String, Object>> rootEnsure(Map<String, Object> args) {
        return jobs.submit(() -> access(args, this::ensure));
    }

    @SdkOperation("root.remember")
    public CompletableFuture<Map<String, Object>> rootRemember(Map<String, Object> args) {
        return jobs.submit(() -> access(args, (root,state) -> {
            check(root,state);
            return remember(root,state,args);
        }));
    }

    @SdkOperation("root.read")
    public Map<String, Object> rootRead(Map<String, Object> args) {
        return access(args, (root,state) -> {
            if (Boolean.TRUE.equals(state.get("known")) || state.get("snapshot") != null) check(root,state);
            return read(root);
        });
    }

    @SdkOperation("root.write")
    public CompletableFuture<Map<String, Object>> rootWrite(Map<String, Object> args) {
        return jobs.submit(() -> write(args, config -> update(config,args)));
    }

    @SdkOperation("root.peers")
    public CompletableFuture<Map<String, Object>> rootPeers(Map<String, Object> args) {
        return jobs.submit(() -> write(args, config -> changePeers(config,args)));
    }

    @FunctionalInterface
    private interface Access {
        Map<String,Object> apply(Path root, Map<String,Object> state) throws IOException;
    }

    @SuppressWarnings("unchecked")
    private Map<String,Object> access(Map<String,Object> args, Access operation) {
        var state = new LinkedHashMap<>((Map<String,Object>)args.get("state"));
        Path root = Path.of((String)state.get("root"));
        try { return operation.apply(root, state); }
        catch (IOException failure) { throw new Unavailable(root, failure.getMessage()); }
    }

    private record Selection(Path root, Path requested, Path cwd, String saved, String old,
                             String explicit, String environment, Map<?,?> roots, Map<?,?> aliases) {}

    private Selection resolve(Map<String,Object> args) {
        var user = registry((String)args.get("registry"));
        var saved = (String)user.get("data_dir");
        String environment = (String) args.get("environment");
        String process = (String) args.get("process");
        String explicit = (String) args.get("explicit");
        String old = process;
        if (old == null) old = environment != null && !environment.isEmpty() ? environment : saved;
        if (old == null) old = (String) args.get("default");
        var roots = (Map<?, ?>) user.getOrDefault("data_roots", Map.of());
        var aliases = (Map<?, ?>) user.getOrDefault("data_aliases", Map.of());
        Path cwd = Path.of((String) args.get("cwd"));
        Path requested = requested(cwd, explicit == null ? old : explicit);
        Path root = resolved(requested, saved, roots, aliases);
        return new Selection(root,requested,cwd,saved,old,explicit,environment,roots,aliases);
    }

    @SuppressWarnings("unchecked")
    private Map<String,Object> open(Selection choice, Map<String,Object> args) {
        Path root = choice.root(), requested = choice.requested();
        String saved = choice.saved(), explicit = choice.explicit(), environment = choice.environment();
        var roots = choice.roots();
        var state = new LinkedHashMap<String, Object>();
        state.put("root", root.toString()); state.put("requested", requested.toString());
        state.put("known", roots.containsKey(root.toString()) || root.toString().equals(saved));
        state.put("expected", roots.get(root.toString()));
        try {
            if (state.get("expected") == null) {
                MountedStorage.checkConfigured(requested);
                if (!root.equals(requested)) MountedStorage.checkConfigured(root);
            }
            if (Boolean.TRUE.equals(state.get("known"))) check(root, state);
        } catch (IOException failure) { throw new Unavailable(root, failure.getMessage()); }
        if (args.get("selection") instanceof Map<?, ?> flags) {
            var previous = new java.util.LinkedHashSet<String>();
            if (Boolean.TRUE.equals(flags.get("persist"))) {
                try { previous.add(resolved(requested(choice.cwd(), choice.old()), saved, roots, choice.aliases()).toString()); }
                catch (Unavailable unavailable) { if (explicit == null) throw unavailable; }
                if (saved != null) previous.add(saved);
                previous.remove(root.toString());
            }
            var options = new LinkedHashMap<>((Map<String, Object>) flags);
            options.put("root", explicit != null); options.put("saved", saved != null);
            options.put("envRoot", environment != null && !environment.isEmpty());
            state.put("selection", org.freequantdb.infrastructure.sqlite.WorkerManagement.selectionSteps(options, List.copyOf(previous)));
        }
        state.put("layout", layout(root));
        return state;
    }

    private Map<String, Object> ensure(Path root, Map<String, Object> state) throws IOException {
        if (Boolean.TRUE.equals(state.get("known")) || Files.exists(root, NO_FOLLOW)) check(root, state);
        else Files.createDirectories(root);
        try (var pin = WINDOWS ? null : FileChannel.open(root)) {
            LocalFileEvidence.directoryIdentity(root);
            layout(root);
            Path hidden = LocalFileEvidence.checked(root, ".state");
            Files.createDirectories(hidden);
            try (var ignored = RootFileLock.acquire(hidden.resolve("layout.lock"))) {
                check(root, state);
                String existing = layout(root);
                for (String name : List.of("catalog", "data"))
                    Files.createDirectories(LocalFileEvidence.checked(root, name));
                for (String name : INTERNAL)
                    Files.createDirectories(LocalFileEvidence.checked(root, ".state/" + name));
                if (existing.equals("empty")) create(hidden.resolve("layout.json"), mapper.writeValueAsBytes(LAYOUT));
                Path marker = LocalFileEvidence.checked(root, ".state/root-id.json");
                if (!Files.exists(marker, NO_FOLLOW)) create(marker, mapper.writeValueAsBytes(UUID.randomUUID().toString().replace("-", "")));
                Path config = LocalFileEvidence.checked(root, ".state/config.json");
                if (!Files.exists(config, NO_FOLLOW)) create(config, settings.defaultDocument());
                state.put("layout", "canonical");
                check(root, state);
            }
        }
        return state;
    }

    private Map<String, Object> remember(Path root, Map<String, Object> state, Map<String, Object> args) throws IOException {
        Object identity = state.get("identity");
        if (identity == null) throw new Unavailable(root, "the data root has not been initialized");
        String key = root.toString(), alias = (String) state.get("requested");
        String registry = (String) args.get("registry");
        boolean select = Boolean.TRUE.equals(args.get("select"));
        var old = registry(registry);
        var roots = (Map<?, ?>) old.getOrDefault("data_roots", Map.of());
        var aliases = (Map<?, ?>) old.getOrDefault("data_aliases", Map.of());
        if (!identity.equals(roots.get(key)) || (!alias.equals(key) && !key.equals(aliases.get(alias))) || (select && !key.equals(old.get("data_dir")))) {
            Path file = Path.of(registry);
            Files.createDirectories(file.getParent());
            try (var ignored = RootFileLock.acquire(file.resolveSibling(file.getFileName() + ".lock"))) {
                check(root, state);
                var outcome = settings.remember(Map.of("path", registry, "root", key, "alias", alias, "identity", identity, "select", select));
                if ("different_storage".equals(outcome.get("status"))) throw new Unavailable(root, "another process recorded different storage for this path");
                if ("different_alias".equals(outcome.get("status"))) throw new Unavailable(Path.of(alias), "another process recorded different storage for this alias");
            }
        }
        state.put("known", true); state.put("expected", identity);
        return state;
    }

    @FunctionalInterface
    private interface ConfigChange { Map<String,Object> apply(Path config) throws IOException; }

    private Map<String,Object> write(Map<String,Object> args, ConfigChange change) {
        return access(args, (root,state) -> {
            check(root,state);
            Path config = LocalFileEvidence.checked(root, ".state/config.json");
            try (var ignored = RootFileLock.acquire(config.resolveSibling("config.json.lock"))) {
                check(root,state);
                return change.apply(config);
            }
        });
    }

    @SuppressWarnings("unchecked")
    private Map<String,Object> update(Path config, Map<String,Object> args) throws IOException {
        return Map.of("settings", settings.writeAt(config, (Map<String,Object>)args.get("updates")));
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> changePeers(Path config, Map<String, Object> args) throws IOException {
        boolean nodes = "nodes".equals(args.get("kind"));
        String key = nodes ? "peer_nodes" : "priority_rules";
        String action = (String) args.get("action");
        var item = (Map<String, Object>) args.get("item");
        if (Boolean.TRUE.equals(args.get("reconnect")))
            throw new IllegalArgumentException("Automatic reconnect is not performed; rules apply to new connections, reconnect explicitly");
        Object endpoint = (nodes || !action.equals("set") ? peers.peersEndpoint(item) : peers.peersPriorityRule(item));
        var saved = settings.readAt(config);
        Object changed = (nodes ? networks.networkNodes(Map.of("current", saved.get(key), "action", action, "item", endpoint)) : networks.networkPriority(Map.of("current", saved.get(key), "action", action, "item", endpoint)));
        if (!nodes) changed = peers.peersPriorityRules(Map.of("rules", changed));
        var written = settings.writeAt(config, saved, Map.of(key, changed));
        return Map.of(key, written.get(key), "upload_limit", written.get("upload_limit"));
    }

    private Map<String, Object> read(Path root) {
        Path file = root.resolve(".state/config.json");
        try { return Map.of("settings", settings.readAt(LocalFileEvidence.checked(root, ".state/config.json"))); }
        catch (IOException error) { throw new IllegalArgumentException("Invalid data root configuration: " + file, error); }
    }

    private Map<String, Object> registry(String location) {
        Path path = Path.of(location);
        try (var file = Files.newInputStream(path)) {
            Map<String, Object> user = mapper.readValue(file, new TypeReference<>() {});
            if (user == null || !(user.getOrDefault("data_roots", Map.of()) instanceof Map<?, ?>)
                    || !(user.getOrDefault("data_aliases", Map.of()) instanceof Map<?, ?>))
                throw new IllegalArgumentException("expected a configuration object and a data root registry");
            if (user.get("data_dir") != null && (!(user.get("data_dir") instanceof String value) || !Path.of(value).isAbsolute()))
                throw new IllegalArgumentException("data_dir must be an absolute path");
            return user;
        } catch (NoSuchFileException absent) { return Map.of(); }
        catch (IOException | IllegalArgumentException error) {
            throw new IllegalArgumentException("Invalid user configuration " + path + ": " + error.getMessage(), error);
        }
    }

    private static Path requested(Path cwd, String name) {
        if (name.isEmpty()) throw new IllegalArgumentException("An explicit data directory cannot be empty");
        return cwd.resolve(name).normalize();
    }

    private static Path resolved(Path requested, String saved, Map<?, ?> roots, Map<?, ?> aliases) {
        if (roots.containsKey(requested.toString()) || requested.toString().equals(saved)) return requested;
        try {
            Path root = canonical(requested, 0);
            if (aliases.get(requested.toString()) instanceof String alias && !root.toString().equals(alias))
                throw new Unavailable(requested, "the recorded directory alias no longer points to " + alias);
            return root;
        } catch (IOException failure) { throw new Unavailable(requested, failure.getMessage()); }
    }

    private static Path canonical(Path path, int depth) throws IOException {
        if (depth > 64) throw new IOException("Too many symbolic links in " + path);
        try { return path.toRealPath(); }
        catch (NoSuchFileException missing) {
            if (Files.isSymbolicLink(path)) return canonical(path.resolveSibling(Files.readSymbolicLink(path)).normalize(), depth + 1);
            if (path.getParent() == null) throw missing;
            return canonical(path.getParent(), depth + 1).resolve(path.getFileName());
        }
    }

    private String layout(Path root) {
        var obsolete = new ArrayList<>(INTERNAL);
        obsolete.addAll(List.of("bundles", "config.json", ".fqdb-layout.lock"));
        obsolete.removeIf(name -> !Files.exists(root.resolve(name), NO_FOLLOW));
        if (!obsolete.isEmpty()) throw new IllegalArgumentException("Unsupported obsolete data layout: " + obsolete + "; use a data root with a magnet catalog");
        Path marker = root.resolve(".state/layout.json");
        if (!Files.exists(marker)) {
            if (Files.exists(root.resolve(".state/config.json"))) throw new IllegalArgumentException("Unrecognized data root: current layout marker is missing");
            return "empty";
        }
        try {
            if (!LAYOUT.equals(mapper.readValue(marker.toFile(), Map.class)))
                throw new IllegalArgumentException("Unsupported data layout; expected the magnet catalog layout (version 3)");
        } catch (IOException invalid) { throw new IllegalArgumentException("Invalid current layout marker", invalid); }
        return "canonical";
    }

    private static void create(Path path, byte[] bytes) throws IOException {
        try { FileOperations.writeAtomic(path, bytes, true); }
        catch (FileAlreadyExistsException ignored) { /* A concurrent initializer owns this immutable file. */ }
    }

    private void check(Path root, Map<String, Object> state) throws IOException {
        try { verify(root, state); }
        catch (Unavailable failure) { throw failure; }
        catch (IllegalArgumentException failure) { throw new Unavailable(root, failure.getMessage()); }
    }

    private void verify(Path root, Map<String, Object> state) throws IOException {
        if (state.get("snapshot") != null) {
            if (!Objects.equals(state.get("snapshot"), stamps(root))) throw new Unavailable(root, "the data directory or its mount has changed");
            return;
        }
        if (!Files.isDirectory(root, NO_FOLLOW)) throw new Unavailable(root, root + " is not a directory");
        var identity = LocalFileEvidence.directoryIdentity(root);
        if (Boolean.TRUE.equals(state.get("known")) && state.get("expected") == null && !layout(root).equals("canonical"))
            throw new Unavailable(root, "the configured data layout is missing");
        Path marker = LocalFileEvidence.checked(root, ".state/root-id.json");
        if (LocalFileEvidence.stamp(marker) == null) {
            if (state.get("expected") != null) throw new Unavailable(root, "the recorded data root marker is missing");
            return;
        }
        String token = mapper.readValue(marker.toFile(), String.class);
        if (token == null || !token.matches("[0-9a-f]{32}")) throw new Unavailable(root, "the data root marker is invalid");
        var storage = new LinkedHashMap<String, Object>();
        storage.put("token", token); storage.put("mount", MountedStorage.identity(root, identity.get(0).longValue()));
        if (state.get("expected") != null && !storage.equals(state.get("expected"))) throw new Unavailable(root, "the path no longer identifies the recorded storage");
        state.put("identity", storage); state.put("snapshot", stamps(root));
    }

    private static List<List<String>> stamps(Path root) throws IOException {
        var result = new ArrayList<List<String>>();
        for (Path dir : List.of(root, root.resolve(".state"), root.resolve("data"), root.resolve("catalog")))
            result.add(LocalFileEvidence.directoryIdentity(dir).stream().map(Object::toString).toList());
        var attributes = LocalFileEvidence.stamp(root.resolve(".state/root-id.json"));
        if (attributes == null) throw new Unavailable(root, "the recorded data root marker is missing");
        result.add(List.of(attributes.get(0).toString(), attributes.get(1).toString(), attributes.get(3).toString()));
        return result;
    }

    private static final class Unavailable extends IllegalArgumentException {
        Unavailable(Path root, String detail) { super("Data directory unavailable: " + root + ". " + detail + ". Restore its storage or select another data directory."); }
    }
}
