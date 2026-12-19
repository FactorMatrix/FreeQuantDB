package org.freequantdb.modules.easytier.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.network.NetworkProfiles;
import org.freequantdb.common.SdkOperation;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.freequantdb.modules.easytier.service.EasyTierHostProfileFiles.Document;

/** Stores the editable host and isolated CLI profiles. Management reads never open a referenced credential. */
@Service
public final class EasyTierManagedNetworks {
    private static final String PREFIX = "easytier-network-";
    private static final String UNREADABLE = "当前组网配置无法读取或格式有误，可重新填写并保存。";
    private final EasyTierHostProfileFiles files;
    private final EasyTierProfileRegistry auth;
    private final AsyncOperations jobs;

    EasyTierManagedNetworks(EasyTierHostProfileFiles files, EasyTierProfileRegistry auth, AsyncOperations jobs) {
        this.files = files;
        this.auth = auth;
        this.jobs = jobs;
    }

    @SdkOperation("easytier.isolated_load")
    public CompletableFuture<Map<String,Object>> isolatedLoad(Map<String, Object> args) {
        return easyTierManagedNetworks(Step.ISOLATED_LOAD, args);
    }

    @SdkOperation("easytier.managed_get")
    public CompletableFuture<Map<String,Object>> managedGet(Map<String, Object> args) {
        return easyTierManagedNetworks(Step.MANAGED_GET, args);
    }

    @SdkOperation("easytier.managed_save")
    public CompletableFuture<Map<String,Object>> managedSave(Map<String, Object> args) {
        return easyTierManagedNetworks(Step.MANAGED_SAVE, args);
    }

    @SdkOperation("easytier.network_list")
    public CompletableFuture<Map<String,Object>> networkList(Map<String, Object> args) {
        return easyTierManagedNetworks(Step.NETWORK_LIST, args);
    }

    @SdkOperation("easytier.network_get")
    public CompletableFuture<Map<String,Object>> networkGet(Map<String, Object> args) {
        return easyTierManagedNetworks(Step.NETWORK_GET, args);
    }

    @SdkOperation("easytier.network_save")
    public CompletableFuture<Map<String,Object>> networkSave(Map<String, Object> args) {
        return easyTierManagedNetworks(Step.NETWORK_SAVE, args);
    }

    @SdkOperation("easytier.host_load")
    public CompletableFuture<Map<String,Object>> hostLoad(Map<String, Object> args) {
        return easyTierManagedNetworks(Step.HOST_LOAD, args);
    }

    enum Step {
        ISOLATED_LOAD, MANAGED_GET, MANAGED_SAVE, NETWORK_LIST,
        NETWORK_GET, NETWORK_SAVE, HOST_LOAD
    }

    private CompletableFuture<Map<String,Object>> easyTierManagedNetworks(Step operation, Map<String, Object> args) {
        return jobs.submit(() -> {
            try {
                return Map.of("value", execute(operation, args));
            } catch (IOException error) {
                throw new IllegalArgumentException("无法访问组网配置文件，请检查目录和文件权限。", error);
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new IllegalArgumentException("组网配置操作被中断。", error);
            }
        });
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> object(Object value) {
        if (!(value instanceof Map<?, ?>)) throw new IllegalArgumentException("请提交一份组网配置。");
        return (Map<String, Object>) value;
    }

    private record Context(Path directory, Path privateHosts, String platform, String interpreter) {
        boolean linux() { return platform.equals("linux"); }
        boolean windows() { return platform.equals("win32"); }
    }

    Object execute(Step operation, Map<String, Object> args) throws IOException, InterruptedException {
        if (operation == Step.ISOLATED_LOAD) {
            Path path = Path.of((String) args.get("path")).toRealPath();
            var profile = files.read(path).profile();
            var publicInfo = Boolean.TRUE.equals(profile.get("public_bootstrap")) || Boolean.TRUE.equals(profile.get("public_network"))
                    ? files.publicAt(path.getParent()) : null;
            return files.validate(profile, path.getParent(), publicInfo, true, false, true);
        }
        Path directory = Path.of((String) args.get("directory"));
        String platform = (String) args.get("platform");
        var c = new Context(directory, args.get("hosts") instanceof String path ? Path.of(path) : null,
                platform, (String) args.get("interpreter"));
        var input = object(args.get("input"));
        if ((operation == Step.NETWORK_LIST) && !input.isEmpty()) throw new IllegalArgumentException("读取本机组网列表无需提交参数。");
        if ((operation == Step.NETWORK_LIST) && !c.linux() && !c.windows()) return Map.of("networks", List.of(), "supported", false);
        try {
            EasyTierPrivateFiles.directory(directory);
        } catch (IOException error) {
            throw new IllegalArgumentException("组网配置目录必须位于当前数据根目录。");
        }
        var publicInfo = files.publicAt(directory);
        return switch (operation) {
            case MANAGED_GET, MANAGED_SAVE -> managed(operation == Step.MANAGED_SAVE, c, input, publicInfo);
            case NETWORK_LIST -> listing(c, publicInfo);
            case NETWORK_GET, HOST_LOAD -> {
                if (!input.keySet().equals(Set.of("id"))) throw new IllegalArgumentException("请选择本机组网。");
                if (!c.linux() && !c.windows()) throw new IllegalArgumentException("EasyTier 组网管理需要 Linux 或 Windows。");
                String id = id(input.get("id"));
                Document doc = network(c, id);
                yield (operation == Step.NETWORK_GET) ? view(c, doc, id, publicInfo) : loadHost(c, doc, id, publicInfo);
            }
            case NETWORK_SAVE -> save(c, input, publicInfo);
            default -> throw new IllegalArgumentException("Unknown EasyTier profile operation");
        };
    }

    private Map<String, Object> response(Context c, Path path, Map<String, Object> profile, Map<String, Object> publicInfo, String error) {
        var result = new LinkedHashMap<String, Object>();
        result.put("path", path.toString());
        result.put("profile", profile);
        result.put("supported", c.linux());
        String command = c.linux() && profile != null && error == null
                ? (c.interpreter() == null ? "sudo fqdb" : "sudo " + shellArg(c.interpreter()) + " -I -m fqdb") + " easytier run --config " + shellArg(path.toString()) : null;
        result.put("command", command);
        result.put("public_config", files.summary(publicInfo));
        if (error != null) result.put("error", error);
        return result;
    }

    private static String shellArg(String value) {
        return value.matches("[a-zA-Z0-9_@%+=:,./-]+") ? value : "'" + value.replace("'", "'\"'\"'") + "'";
    }

    private Map<String, Object> managed(boolean save, Context c, Map<String, Object> input,
                                        Map<String, Object> publicInfo) throws IOException {
        String role = (String) files.request(save ? "save" : "read", input, c.platform());
        Path legacy = c.directory().resolve("easytier.toml");
        Path path = role == null ? legacy : c.directory().resolve("easytier-" + role + ".toml");
        if (save) {
            var profile = object(input.get("profile"));
            String error = files.roleError(profile, role);
            if (error != null) throw new IllegalArgumentException(error);
            files.validate(profile, c.directory(), publicInfo, true, false, true);
            String name = null;
            try {
                name = read(c, path, false).name();
            } catch (IOException | IllegalArgumentException ignored) { }
            EasyTierPrivateFiles.write(path, files.serialize(profile, name), false);
            return response(c, path, profile, publicInfo, null);
        }
        if (!c.linux()) return response(c, path, null, null, null);
        for (Path candidate : role == null ? List.of(path) : List.of(path, legacy)) {
            Document doc;
            try {
                doc = read(c, candidate, false);
            } catch (NoSuchFileException ignored) {
                continue;
            } catch (IOException | IllegalArgumentException error) {
                return response(c, path, null, publicInfo, UNREADABLE);
            }
            var profile = doc.profile();
            boolean joining = profile.containsKey("peer_file") || profile.containsKey("package") || profile.containsKey("public_network");
            if (!candidate.equals(path) && !role.equals(joining ? "join" : "host")) break;
            String error = files.roleError(profile, role);
            return response(c, candidate, profile, publicInfo, error == null ? files.configError(profile, publicInfo) : error);
        }
        return response(c, path, null, publicInfo, null);
    }

    private Document read(Context c, Path path, boolean named) throws IOException {
        var doc = files.read(path);
        files.validate(doc.profile(), c.directory(), null, false, named, !c.windows());
        return doc;
    }

    private static String id(Object raw) {
        if (raw instanceof String s && (s.equals("legacy") || s.matches("[a-f0-9]{32}"))) return s;
        throw new IllegalArgumentException("无效的本机组网标识。");
    }

    private Document network(Context c, String id) {
        boolean legacy = id.equals("legacy");
        for (String name : legacy ? List.of("easytier-host.toml", "easytier.toml") : List.of(PREFIX + id + ".toml")) {
            try {
                var doc = read(c, c.directory().resolve(name), !legacy);
                if (files.roleError(doc.profile(), "host") == null && (legacy || doc.name() != null)) {
                    return new Document(doc.path(), doc.name() == null ? "现有组网" : doc.name(), doc.profile());
                }
            } catch (IOException | IllegalArgumentException ignored) { }
        }
        throw new IllegalArgumentException("未找到可读取的本机组网配置。");
    }

    private Map<String, Object> view(Context c, Document doc, String id, Map<String, Object> publicInfo) {
        var result = response(c, doc.path(), doc.profile(), publicInfo, files.configError(doc.profile(), publicInfo));
        if (!doc.profile().containsKey("instance_dir")) {
            result.put("native", true);
            result.put("command", null);
        }
        if (c.windows()) {
            result.put("supported", true);
            result.put("command", null);
        }
        result.put("id", id);
        result.put("name", doc.name());
        result.put("auth_mode", doc.profile().getOrDefault("auth_mode", "shared_password"));
        return result;
    }

    private Object listing(Context c, Map<String, Object> publicInfo) throws IOException {
        var ids = new ArrayList<String>();
        ids.add("legacy");
        try (var paths = Files.newDirectoryStream(c.directory(), PREFIX + "*.toml")) {
            for (Path path : paths) {
                String name = path.getFileName().toString();
                String id = name.substring(PREFIX.length(), name.length() - 5);
                if (id.matches("[a-f0-9]{32}")) ids.add(id);
            }
        }
        var rows = new ArrayList<Map<String, Object>>();
        for (String id : ids) {
            try {
                var row = view(c, network(c, id), id, publicInfo);
                row.keySet().retainAll(Set.of("id", "name", "auth_mode", "path", "command", "native"));
                rows.add(row);
            } catch (IllegalArgumentException ignored) { }
        }
        rows.sort(Comparator.comparing((Map<String, Object> row) -> ((String) row.get("name")).toUpperCase(Locale.ROOT).toLowerCase(Locale.ROOT))
                .thenComparing(row -> (String) row.get("id")));
        return Map.of("networks", rows, "supported", true);
    }

    private Object save(Context c, Map<String, Object> input, Map<String, Object> publicInfo) throws IOException, InterruptedException {
        boolean create = (boolean) files.request("network", input, c.platform());
        String id = create ? UUID.randomUUID().toString().replace("-", "") : id(input.get("id"));
        String name = files.name(input.get("name"));
        var profile = new LinkedHashMap<>(object(input.get("profile")));
        String error = files.roleError(profile, "host");
        if (error != null) throw new IllegalArgumentException(error);
        Path path = create ? c.directory().resolve(PREFIX + id + ".toml") : network(c, id).path();
        byte[] secret = null;
        String filename = "easytier-auth-" + id + ".toml";
        if (input.containsKey("auth")) {
            secret = files.credentials(object(input.get("auth")));
            profile.put("credentials", filename);
        }
        files.validate(profile, c.directory(), publicInfo, true, !id.equals("legacy"), !c.windows());
        if (secret == null) {
            EasyTierPrivateFiles.write(path, files.serialize(profile, name), create);
        } else {
            Path credentials = c.directory().resolve(filename);
            if (c.windows()) {
                Path privateDir = c.privateHosts().resolve(id);
                EasyTierPrivateFiles.secure(privateDir);
                credentials = privateDir.resolve(filename);
                profile.put("credentials", credentials.toString());
            }
            EasyTierHostProfileFiles.writePair(path, files.serialize(profile, name), credentials, secret);
        }
        return view(c, new Document(path, name, profile), id, publicInfo);
    }

    private Object loadHost(Context c, Document doc, String id, Map<String, Object> publicInfo) throws IOException, InterruptedException {
        var p = files.validate(doc.profile(), c.directory(), publicInfo, true, true, !c.windows());
        Path credentials = Path.of((String) p.get("credentials"));
        if (c.windows()) {
            credentials = Path.of((String) auth.easytierLocalPath(Map.of("value", credentials.normalize().toString())));
            if (credentials.getFileName().toString().equals("easytier-auth-" + id + ".toml")) {
                Path privateDir = c.privateHosts().resolve(id);
                EasyTierPrivateFiles.secure(privateDir);
                if (!privateDir.equals(credentials.getParent())) throw new IllegalArgumentException("组网凭据路径与当前网络不匹配。");
            }
        }
        var runtime = auth.readAuth(credentials, "shared_password");
        for (String field : List.of("auth_mode", "bootstrap", "virtual_ip", "instance_dir")) runtime.put(field, p.get(field));
        runtime.put("ipv4_subnet", NetworkProfiles.subnetOfInterface(p.get("virtual_ip")));
        return runtime;
    }
}
