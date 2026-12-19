package org.freequantdb.modules.easytier.service;

import java.util.concurrent.CompletableFuture;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.network.NetworkProfiles;
import org.freequantdb.common.SdkOperation;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;
import org.tomlj.Toml;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Transactional metadata and separately stored private EasyTier connection credentials. */
@Service
public class EasyTierProfileRegistry {
    private static final Map<String, Object> PUBLIC = Map.of("id", "public", "name", "FreeQuantDB 公开组网");
    private static final int MAX_REGISTRY = 32 * 1024 * 1024;
    private static final int MAX_AUTH = 65536;
    private static final String REGISTRY = "easytier-windows-profiles";
    private static final List<String> LOCAL_FILES = List.of("credentials", "peer_file");
    private final ObjectMapper mapper;
    private final NetworkProfiles profiles;
    private final EasyTierRoutes routes;
    private final AsyncOperations jobs;
    private final ExecutorService files = Executors.newFixedThreadPool(2);

    public EasyTierProfileRegistry(ObjectMapper mapper, NetworkProfiles profiles, EasyTierRoutes routes, AsyncOperations jobs) {
        this.mapper = mapper;
        this.profiles = profiles;
        this.routes = routes;
        this.jobs = jobs;
    }

    @SdkOperation("easytier.profile_list")
    public CompletableFuture<Map<String, Object>> profileList(Map<String, Object> args) {
        return easyTierProfileRegistry(Step.PROFILE_LIST, args);
    }

    @SdkOperation("easytier.profile_get")
    public CompletableFuture<Map<String, Object>> profileGet(Map<String, Object> args) {
        return easyTierProfileRegistry(Step.PROFILE_GET, args);
    }

    @SdkOperation("easytier.profile_save")
    public CompletableFuture<Map<String, Object>> profileSave(Map<String, Object> args) {
        return easyTierProfileRegistry(Step.PROFILE_SAVE, args);
    }

    @SdkOperation("easytier.profile_remove")
    public CompletableFuture<Map<String, Object>> profileRemove(Map<String, Object> args) {
        return easyTierProfileRegistry(Step.PROFILE_REMOVE, args);
    }

    @SdkOperation("easytier.profile_load")
    public CompletableFuture<Map<String, Object>> profileLoad(Map<String, Object> args) {
        return easyTierProfileRegistry(Step.PROFILE_LOAD, args);
    }

    @SdkOperation("easytier.profile_read_auth")
    public CompletableFuture<Map<String, Object>> profileReadAuth(Map<String, Object> args) {
        return easyTierProfileRegistry(Step.PROFILE_READ_AUTH, args);
    }

    @SdkOperation("easytier.private_directory")
    public CompletableFuture<Map<String, Object>> privateDirectory(Map<String, Object> args) {
        return easyTierProfileRegistry(Step.PRIVATE_DIRECTORY, args);
    }

    @SdkOperation("easytier.private_path")
    public Object easytierPrivatePath(Map<String, Object> args) {
        return privatePath(args).toString();
    }

    @SdkOperation("easytier.local_path")
    public Object easytierLocalPath(Map<String, Object> args) {
        return localPath(args.get("value")).toString();
    }

    enum Step {
        PROFILE_LIST, PROFILE_GET, PROFILE_SAVE, PROFILE_REMOVE,
        PROFILE_LOAD, PROFILE_READ_AUTH, PRIVATE_DIRECTORY
    }

    private CompletableFuture<Map<String, Object>> easyTierProfileRegistry(Step operation, Map<String, Object> args) {
        return jobs.submit(files, () -> Map.of("value", execute(operation, args)));
    }

    private Path privatePath(Map<String, Object> args) {
        if (!(args.get("kind") instanceof String kind) || !Set.of("hosts", "connections").contains(kind)
                || !(args.get("id") instanceof String id) || !id.matches("legacy|[0-9a-f]{32}"))
            throw new IllegalArgumentException("无效的组网凭据目录标识。");
        Path root = EasyTierProcess.path(args.get("root"));
        if (!EasyTierPrivateFiles.WINDOWS) return root.resolve(".state/state/easytier-" + kind).resolve(id);
        try {
            Path base = EasyTierProcess.path(args.get("appdata"));
            String token = mapper.readValue(root.resolve(".state/root-id.json").toFile(), String.class);
            byte[] identity = (token + "\0" + root.toString().toLowerCase(Locale.ROOT)).getBytes(StandardCharsets.UTF_8);
            var digest = java.security.MessageDigest.getInstance("SHA-256");
            String key = java.util.HexFormat.of().formatHex(digest.digest(identity));
            return base.resolve("FQDB/easytier-" + kind).resolve(key).resolve(id);
        } catch (IOException | java.security.NoSuchAlgorithmException error) {
            throw new IllegalArgumentException("无法读取本机组网凭据目录标识。", error);
        }
    }

    @PreDestroy void close() {
        files.shutdownNow();
    }

    Object execute(Step operation, Map<String, Object> args) {
        if (operation == Step.PROFILE_READ_AUTH) {
            return readAuth(EasyTierProcess.path(args.get("path")), args.get("mode"));
        }
        if (operation == Step.PRIVATE_DIRECTORY) {
            try {
                EasyTierPrivateFiles.secure(EasyTierProcess.path(args.get("path")));
                return true;
            } catch (IOException | InterruptedException error) {
                if (error instanceof InterruptedException) Thread.currentThread().interrupt();
                throw new IllegalArgumentException("无法创建或验证本机组网凭据目录的访问权限。");
            }
        }
        if ((operation == Step.PROFILE_GET) && "public".equals(args.get("id"))) return PUBLIC;
        Path directory = EasyTierProcess.path(args.get("directory"));
        Path connections = EasyTierProcess.path(args.get("connections"));
        Path path = directory.resolve(REGISTRY + ".json");
        Path lock = directory.resolve(REGISTRY + ".lock");
        try {
            EasyTierPrivateFiles.directory(directory);
        } catch (IOException error) {
            throw new IllegalArgumentException("连接配置目录必须位于当前数据根目录。");
        }
        try {
            EasyTierPrivateFiles.regular(lock);
        } catch (NoSuchFileException ignored) {
        } catch (IOException error) {
            throw new IllegalArgumentException("本机组网连接配置无法读取。");
        }
        try (var channel = FileChannel.open(lock, StandardOpenOption.CREATE, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
             var ignored = lock(channel)) {
            Map<String, Map<String, Object>> saved = read(path, connections);
            return switch (operation) {
                case PROFILE_LIST -> summaries(saved);
                case PROFILE_GET -> selected(saved, id(args.get("id")));
                case PROFILE_LOAD -> load(connections, selected(saved, id(args.get("id"))));
                case PROFILE_REMOVE -> change(path, connections, saved, id(args.get("id")), null);
                case PROFILE_SAVE -> change(path, connections, saved,
                        args.containsKey("id") ? id(args.get("id")) : null, argsMap(args.get("profile")));
                default -> throw new IllegalArgumentException("Unknown EasyTier connection profile operation");
            };
        } catch (IOException | InterruptedException error) {
            if (error instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new IllegalArgumentException("无法访问本机组网连接配置。");
        }
    }

    private static FileLock lock(FileChannel channel) throws IOException, InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        do {
            try {
                FileLock lock = channel.tryLock();
                if (lock != null) return lock;
            } catch (OverlappingFileLockException ignored) {
                // Another Java thread is writing this registry.
            }
            Thread.sleep(50);
        } while (System.nanoTime() < deadline);
        throw new IOException("EasyTier profile registry lock timeout");
    }

    private static String id(Object raw) {
        if (!(raw instanceof String name) || !name.matches("[0-9a-f]{32}")) {
            throw new IllegalArgumentException("请选择已保存的自定义连接。");
        }
        return name;
    }

    private static Map<String, Object> argsMap(Object raw) {
        if (!(raw instanceof Map<?, ?> object)) throw new IllegalArgumentException("Invalid EasyTier profile");
        var map = new LinkedHashMap<String, Object>();
        object.forEach((key, value) -> map.put(String.valueOf(key), value));
        return map;
    }

    private static Path localPath(Object value) {
        if (printable(value) && value instanceof String text) {
            try {
                Path path = Path.of(text.strip());
                if (path.isAbsolute() && !text.strip().startsWith("\\\\") && !text.strip().startsWith("//")) {
                    for (Path name : path) {
                        String entry = name.toString();
                        if (entry.equals("..") || (EasyTierPrivateFiles.WINDOWS && (entry.contains(":")
                                || entry.toUpperCase(Locale.ROOT).matches("(CON|PRN|AUX|NUL|CONIN\\$|CONOUT\\$|COM[1-9¹²³]|LPT[1-9¹²³])(?:\\..*| *)")))) {
                            throw new InvalidPathException(entry, "Reserved component");
                        }
                    }
                    return path;
                }
            } catch (InvalidPathException ignored) {
                // Do not echo the local path in the error message.
            }
        }
        throw new IllegalArgumentException("请输入本机文件的绝对路径。");
    }

    private static boolean printable(Object value) {
        return value instanceof String text && !text.isBlank() && text.codePoints().allMatch(point -> {
            int kind = Character.getType(point);
            return point == 32 || (kind != Character.CONTROL && kind != Character.FORMAT && kind != Character.SURROGATE
                    && kind != Character.PRIVATE_USE && kind != Character.UNASSIGNED && kind != Character.SPACE_SEPARATOR
                    && kind != Character.LINE_SEPARATOR && kind != Character.PARAGRAPH_SEPARATOR);
        });
    }

    private Map<String, Object> normalize(Map<String, Object> shape) {
        var normalized = argsMap(profiles.networkClientForm(Map.of("profile", shape)));
        Path credentials = localPath(normalized.get("credentials"));
        normalized.put("credentials", credentials.toString());
        if (normalized.containsKey("peer_file")) {
            Path peer = localPath(normalized.get("peer_file"));
            if (peer.equals(credentials)) throw new IllegalArgumentException("节点文件和入网凭据文件需要分别保存。");
            normalized.put("peer_file", peer.toString());
        }
        return normalized;
    }

    private static Path storedFile(Path root, Object value) {
        if (printable(value) && value instanceof String text) {
            Path relative = Path.of(text);
            if (relative.getRoot() == null && text.indexOf('\\') < 0) {
                return localPath(root.resolve(relative).toString());
            }
        }
        return localPath(value);
    }

    private static Path relocatedCredential(Path root, Path connections, String identity, Path file) {
        if (file.getFileName() == null || !connections.startsWith(root)) return file;
        Path candidate = connections.resolve(identity).resolve(file.getFileName());
        // Older registries wrote absolute paths for imported credentials.
        if (!file.equals(candidate) && imported(connections, candidate) && file.endsWith(root.relativize(candidate))
                && Files.isRegularFile(candidate, LinkOption.NOFOLLOW_LINKS)) return candidate;
        return file;
    }

    private Map<String, Map<String, Object>> read(Path path, Path connections) {
        var registry = new LinkedHashMap<String, Map<String, Object>>();
        Path root = path.getParent().getParent();
        try {
            Map<String, Object> documents = mapper.readValue(EasyTierPrivateFiles.read(path, MAX_REGISTRY, false, false),
                    new TypeReference<Map<String, Object>>() {});
            if (documents == null) throw new IllegalArgumentException("Invalid EasyTier profile registry");
            documents.forEach((identity, value) -> {
                String profileId = id(identity);
                var fields = argsMap(value);
                for (String key : LOCAL_FILES) {
                    if (!fields.containsKey(key)) continue;
                    Path file = storedFile(root, fields.get(key));
                    if (key.equals("credentials")) file = relocatedCredential(root, connections, profileId, file);
                    fields.put(key, file.toString());
                }
                registry.put(profileId, normalize(fields));
            });
        } catch (NoSuchFileException ignored) {
            // There are no saved profiles yet.
        } catch (IOException | IllegalArgumentException error) {
            throw new IllegalArgumentException("本机组网连接配置无法读取或格式有误。");
        }
        return registry;
    }

    private byte[] serialize(Path path, Map<String, Map<String, Object>> profiles) throws IOException {
        Path root = path.getParent().getParent();
        var stored = new LinkedHashMap<String, Map<String, Object>>();
        profiles.forEach((identity, fields) -> {
            var row = new LinkedHashMap<>(fields);
            for (String key : LOCAL_FILES) {
                if (!row.containsKey(key)) continue;
                Path file = Path.of((String) row.get(key)).normalize();
                if (file.startsWith(root) && !file.equals(root)) {
                    String relative = root.relativize(file).toString().replace(file.getFileSystem().getSeparator(), "/");
                    if (relative.indexOf('\\') < 0) row.put(key, relative);
                }
            }
            stored.put(identity, row);
        });
        return mapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(stored);
    }

    private static Map<String, Object> selected(Map<String, Map<String, Object>> profiles, String id) {
        Map<String, Object> fields = profiles.get(id);
        if (fields == null) throw new IllegalArgumentException("自定义连接不存在。");
        var result = new LinkedHashMap<>(fields);
        result.put("id", id);
        return result;
    }

    private static List<Map<String, Object>> summaries(Map<String, Map<String, Object>> profiles) {
        var rows = new ArrayList<Map<String, Object>>();
        profiles.forEach((identity, fields) -> rows.add(Map.of("id", identity, "name", fields.get("name"),
                "auth_mode", fields.get("auth_mode"), "ipv4_subnet", fields.get("ipv4_subnet"))));
        rows.sort(Comparator
                .comparing((Map<String, Object> row) -> ((String) row.get("name")).toUpperCase(Locale.ROOT).toLowerCase(Locale.ROOT))
                .thenComparing(row -> (String) row.get("id")));
        rows.add(0, PUBLIC);
        return rows;
    }

    private Map<String, Object> change(Path registry, Path connections, Map<String, Map<String, Object>> saved,
                                       String identity, Map<String, Object> requested) throws IOException, InterruptedException {
        Map<String, Object> previous = identity == null ? null : selected(saved, identity);
        if (identity == null) identity = token();
        Path imported = null;
        byte[] auth = null;
        if (requested == null) {
            saved.remove(identity);
        } else {
            if (requested.containsKey("auth_toml")) {
                if (requested.containsKey("credentials")) throw new IllegalArgumentException("请上传认证文件，或填写已有文件路径。");
                Object contents = requested.remove("auth_toml");
                if (!(contents instanceof String text) || text.isEmpty() || !StandardCharsets.UTF_8.newEncoder().canEncode(text)
                        || text.getBytes(StandardCharsets.UTF_8).length > MAX_AUTH) {
                    throw new IllegalArgumentException("请选择不超过 64 KiB 且有内容的 UTF-8 TOML 认证文件。");
                }
                var parsed = parseAuth(text, requested.getOrDefault("auth_mode", "shared_password"));
                var canonical = new StringBuilder();
                for (var field : parsed.entrySet()) {
                    canonical.append(field.getKey()).append(" = ").append(mapper.writeValueAsString(field.getValue())).append('\n');
                }
                auth = canonical.toString().getBytes(StandardCharsets.UTF_8);
                if (auth.length > MAX_AUTH) throw new IllegalArgumentException("认证文件转换后超过 64 KiB。");
                imported = connections.resolve(identity).resolve("auth-" + token() + ".toml");
                requested.put("credentials", imported.toString());
            }
            saved.put(identity, normalize(requested));
        }
        byte[] contents = serialize(registry, saved);
        if (contents.length > MAX_REGISTRY) throw new IllegalArgumentException("本机组网连接配置超过大小限制。");
        if (imported != null) {
            EasyTierPrivateFiles.secure(imported.getParent());
            EasyTierPrivateFiles.write(imported, auth, true);
        }
        try {
            EasyTierPrivateFiles.write(registry, contents, false);
        } catch (IOException error) {
            if (imported != null) {
                try {
                    var current = read(registry, connections).get(identity);
                    if (current == null || !imported.toString().equals(current.get("credentials"))) Files.deleteIfExists(imported);
                } catch (IOException | IllegalArgumentException ignored) {
                    // An ambiguous write must never remove possibly committed credentials.
                }
            }
            throw error;
        }
        discardOld(connections, previous, saved);
        return requested == null ? Map.of("id", identity) : selected(saved, identity);
    }

    private static String token() { return UUID.randomUUID().toString().replace("-", ""); }

    private static boolean imported(Path connections, Path file) {
        Path parent = file.getParent();
        return parent != null && connections.equals(parent.getParent()) && parent.getFileName().toString().matches("[0-9a-f]{32}")
                && file.getFileName().toString().matches("auth-[0-9a-f]{32}\\.toml");
    }

    private static void discardOld(Path connections, Map<String, Object> previous, Map<String, Map<String, Object>> saved) {
        if (previous == null) return;
        Path file = Path.of((String) previous.get("credentials"));
        if (!imported(connections, file) || saved.values().stream().anyMatch(row -> file.equals(Path.of((String) row.get("credentials"))))) return;
        try {
            if (!Files.isDirectory(file.getParent(), LinkOption.NOFOLLOW_LINKS)) return;
            EasyTierPrivateFiles.secure(file.getParent());
            Files.deleteIfExists(file);
        } catch (IOException | IllegalArgumentException ignored) {
            // Keep an unreachable private file if it cannot safely be removed.
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        }
    }

    private Map<String, Object> load(Path connections, Map<String, Object> profile) throws IOException, InterruptedException {
        Path credentials = Path.of((String) profile.get("credentials"));
        if (imported(connections, credentials)) EasyTierPrivateFiles.secure(credentials.getParent());
        var runtime = readAuth(credentials, profile.get("auth_mode"));
        for (String key : List.of("bootstrap", "ipv4_subnet", "auth_mode", "virtual_ip")) {
            if (profile.containsKey(key)) runtime.put(key, profile.get(key));
        }
        if (profile.containsKey("peer_file")) {
            try {
                Object data = mapper.readValue(EasyTierPrivateFiles.read(Path.of((String) profile.get("peer_file")), MAX_AUTH, false, true), Object.class);
                var args = new LinkedHashMap<String, Object>();
                args.put("data", data);
                args.put("subnet", profile.get("ipv4_subnet"));
                String local = (String) profile.get("virtual_ip");
                args.put("local", local == null ? null : local.split("/", 2)[0]);
                var peer = argsMap(routes.overlayPeerFile(args));
                runtime.put("peer_endpoint", List.of(peer.get("ip"), peer.get("port")));
            } catch (IOException | IllegalArgumentException error) {
                throw new IllegalArgumentException("无法读取组网节点文件。请检查文件路径、虚拟 IPv4 地址和 TCP 端口。");
            }
        }
        return runtime;
    }

    Map<String, Object> readAuth(Path path, Object mode) {
        String text;
        try {
            byte[] bytes = EasyTierPrivateFiles.read(path, MAX_AUTH, true, true);
            text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        } catch (IOException error) {
            throw authError();
        }
        return parseAuth(text, mode);
    }

    private Map<String, Object> parseAuth(String raw, Object mode) {
        if (mode == null) throw authError();
        var parsed = Toml.parse(raw.startsWith("\ufeff") ? raw.substring(1) : raw);
        if (parsed.hasErrors()) throw authError();
        var document = new LinkedHashMap<String, Object>();
        for (String key : parsed.keySet()) document.put(key, parsed.get(List.of(key)));
        profiles.networkCredentials(Map.of("mode", mode, "fields", List.copyOf(document.keySet()),
                "validText", document.values().stream().allMatch(EasyTierProfileRegistry::printable)));
        return document;
    }

    private static IllegalArgumentException authError() {
        return new IllegalArgumentException("无法读取本机凭据，请检查文件路径、权限和 TOML 格式。");
    }
}
