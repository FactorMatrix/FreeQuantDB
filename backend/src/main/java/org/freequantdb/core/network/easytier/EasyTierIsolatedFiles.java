package org.freequantdb.core.network.easytier;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.freequantdb.core.management.EasyTierRoutes;
import org.freequantdb.core.network.NetworkProfiles;
import org.springframework.stereotype.Component;
import org.tomlj.Toml;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

@Component
final class EasyTierIsolatedFiles {
    static final Path DATABASES = Path.of("/var/lib/fqdb-easytier");
    private final EasyTierConfig config;
    private final ObjectMapper mapper;
    private final EasyTierRoutes routes;

    EasyTierIsolatedFiles(EasyTierConfig config, ObjectMapper mapper, EasyTierRoutes routes) {
        this.config = config;
        this.mapper = mapper;
        this.routes = routes;
    }

    static Path initialize(Path requested) throws IOException {
        if (!System.getProperty("os.name").equalsIgnoreCase("linux"))
            throw new IllegalArgumentException("The isolated EasyTier instance requires Linux");
        Path directory = requested.toFile().getCanonicalFile().toPath();
        Files.createDirectories(directory, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        requirePrivate(directory, true, "EasyTier requires a private instance directory owned by the BT user (0700)");
        Path marker = directory.resolve(".fqdb-easytier");
        if (Files.isSymbolicLink(marker) || Files.isSymbolicLink(directory.resolve("data-root")))
            throw new IllegalArgumentException("EasyTier instance data must stay inside its private directory");
        if (!Files.exists(marker, LinkOption.NOFOLLOW_LINKS)) {
            try (var names = Files.list(directory)) {
                if (names.findAny().isPresent()) throw new IllegalArgumentException("Use an empty directory for this EasyTier instance");
            }
            EasyTierPrivateFiles.write(marker, "1\n".getBytes(StandardCharsets.UTF_8), true);
        }
        if (!new String(EasyTierPrivateFiles.read(marker, 32, false, false), StandardCharsets.UTF_8).equals("1\n"))
            throw new IllegalArgumentException("Invalid EasyTier instance owner or marker");
        return directory;
    }

    static void version(Path binary) {
        try {
            String output = new String(EasyTierProcess.output(java.util.List.of(binary.toString(), "--version"), binary.getParent(), 5),
                    StandardCharsets.UTF_8).strip();
            if (!output.equals("easytier-core " + EasyTierProcess.BUILD)) {
                throw new IllegalArgumentException("独立入网凭据需要已验证的官方 EasyTier v2.7.1。共享密码模式仍可使用原版本。");
            }
        } catch (IOException | java.util.concurrent.ExecutionException error) {
            throw new IllegalArgumentException("无法确认 EasyTier 版本，不能启动独立入网凭据模式。");
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalArgumentException("无法确认 EasyTier 版本，不能启动独立入网凭据模式。");
        }
    }

    static Path database(Path directory, Path profile, Path instance, int uid) throws IOException {
        try {
            Files.createDirectory(directory, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        } catch (FileAlreadyExistsException ignored) { }
        requirePrivate(directory, true, "EasyTier 凭据库必须位于管理员专用目录。");
        String identity = uid + "\0" + profile.toFile().getCanonicalPath() + "\0" + instance;
        String digest;
        try { digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(identity.getBytes(StandardCharsets.UTF_8))); }
        catch (NoSuchAlgorithmException error) { throw new IllegalStateException(error); }
        Path file = directory.resolve(digest + ".json");
        try { requirePrivate(file, false, "EasyTier 凭据库需要管理员私有的常规文件。"); }
        catch (NoSuchFileException ignored) { }
        return file;
    }

    private static void requirePrivate(Path path, boolean directory, String message) throws IOException {
        var info = Files.readAttributes(path, "unix:uid,mode", LinkOption.NOFOLLOW_LINKS);
        int mode = (int) info.get("mode");
        if ((mode & 0170000) != (directory ? 0040000 : 0100000) || (mode & 077) != 0
                || (int) info.get("uid") != EasyTierPrivateFiles.Linux.INSTANCE.geteuid()) throw new IllegalArgumentException(message);
    }

    Object peer(Path file, String subnet, String local) throws IOException {
        Object peer = mapper.readValue(EasyTierPrivateFiles.read(file, 65536, false, false), Object.class);
        var args = new LinkedHashMap<String, Object>();
        args.put("data", peer);
        args.put("subnet", subnet);
        args.put("local", local);
        return routes.handle("overlay.peer_file", args);
    }

    String config(Map<String, Object> profile, String iface, String hostname, Object db, Object dhcp) throws IOException {
        boolean credential = "credential".equals(profile.get("auth_mode")) && profile.containsKey("peer_file");
        Object auth = profile.get("public_config");
        if (auth == null) auth = auth(Path.of((String) profile.get("credentials")), credential ? "credential" : "network_secret");
        var args = new LinkedHashMap<String, Object>();
        args.put("profile", profile);
        args.put("auth", auth);
        args.put("interface", iface);
        args.put("credentialFile", db);
        args.put("dhcp", dhcp);
        args.put("hostname", hostname);
        return (String) config.handle("easytier.config_isolated", args);
    }

    private Map<String, Object> auth(Path path, String field) {
        byte[] bytes;
        try { bytes = EasyTierPrivateFiles.readLinux(path, 65536, true, false); }
        catch (IOException error) { throw new IllegalArgumentException("EasyTier credentials require a private regular file (0600)"); }
        String text;
        try { text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString(); }
        catch (IOException error) { throw new IllegalArgumentException("Invalid EasyTier credentials file"); }
        var toml = Toml.parse(text);
        if (toml.hasErrors()) throw new IllegalArgumentException("Invalid EasyTier credentials file");
        if (!toml.keySet().equals(Set.of("network_name", field)) || !NetworkProfiles.text(toml.get(field))
                || !NetworkProfiles.text(toml.get("network_name"))) throw new IllegalArgumentException("Supply network_name and " + field + " in the credentials file");
        return Map.of("network_name", toml.get("network_name"), field, toml.get(field));
    }
}
