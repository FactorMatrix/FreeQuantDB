package org.freequantdb.modules.easytier.service;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.interfaces.sdk.ManagementDomain;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.net.Authenticator;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.PasswordAuthentication;
import java.net.Proxy;
import java.net.SocketException;
import java.net.URI;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.zip.ZipFile;

/** Verify and cache the first-use runtime separately from Java and from BT disk operations. */
@Service
public class EasyTierRuntime implements ManagementDomain {
    static final int MAX_ARCHIVE = 64 * 1024 * 1024;
    record Asset(String directory, String sha256, Map<String, String> files) {}
    record Manifest(String version, Map<String, Asset> assets) {}

    @FunctionalInterface
    interface ArchiveSource {
        InputStream open() throws IOException;
    }

    private final AsyncOperations jobs;
    private final Manifest manifest;
    private final java.util.concurrent.ExecutorService installer = Executors.newSingleThreadExecutor();

    public EasyTierRuntime(ObjectMapper mapper, AsyncOperations jobs) throws IOException {
        this.jobs = jobs;
        try (var resource = getClass().getResourceAsStream("/org/freequantdb/core/network/easytier-runtime.json")) {
            if (resource == null) throw new IOException("Missing pinned EasyTier release manifest");
            manifest = mapper.readValue(resource, Manifest.class);
        }
    }

    @Override
    public Set<String> operations() {
        return Set.of("easytier.runtime_install");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        boolean windows = EasyTierPrivateFiles.WINDOWS;
        if (windows != Boolean.TRUE.equals(args.get("windows"))) throw new IllegalArgumentException("EasyTier runtime requires Linux or Windows");
        Path cache = EasyTierProcess.path(args.get("cache"));
        return jobs.submit(installer, () -> {
            try {
                return Map.of("paths", binaries(cache).stream().map(Path::toString).toList());
            } catch (IOException error) {
                throw new IllegalArgumentException("Could not prepare the official EasyTier runtime");
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new IllegalArgumentException("EasyTier runtime installation was interrupted");
            }
        });
    }

    List<Path> binaries(Path cache) throws IOException, InterruptedException {
        boolean windows = EasyTierPrivateFiles.WINDOWS;
        if (!windows && !System.getProperty("os.name").equalsIgnoreCase("linux"))
            throw new IllegalArgumentException("EasyTier runtime requires Linux or Windows");
        String machine = switch (System.getProperty("os.arch").toLowerCase(Locale.ROOT)) {
            case "amd64", "x86_64" -> "x86_64";
            case "aarch64", "arm64" -> windows ? "arm64" : "aarch64";
            default -> throw new IllegalArgumentException("EasyTier runtime requires x64 or ARM64");
        };
        String name = "easytier-" + (windows ? "windows" : "linux") + "-" + machine;
        Asset asset = manifest.assets().get(name);
        String version = manifest.version();
        URI uri = URI.create("https://github.com/EasyTier/EasyTier/releases/download/" + version + "/" + name + "-" + version + ".zip");
        Path installed = install(cache, name, asset, () -> openArchive(uri), !windows, MAX_ARCHIVE);
        String suffix = windows ? ".exe" : "";
        return List.of(installed.resolve("easytier-core" + suffix), installed.resolve("easytier-cli" + suffix));
    }

    @PreDestroy void close() {
        installer.shutdownNow();
    }

    static Path install(Path cache, String name, Asset asset, ArchiveSource archive, boolean executable, int limit)
            throws IOException, InterruptedException {
        Files.createDirectories(cache);
        Path installed = cache.resolve(asset.directory());
        Path lockPath = cache.resolve(asset.directory() + ".lock");
        try (var channel = FileChannel.open(lockPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
             var lock = waitForLock(channel)) {
            if (verified(installed, asset)) return installed;

            Path staging = Files.createTempDirectory(cache, name + "-");
            try {
                Path zip = staging.resolve("easytier.zip");
                fetch(archive, zip, asset.sha256(), limit);
                try (var bundle = new ZipFile(zip.toFile())) {
                    for (var member : asset.files().entrySet()) {
                        String filename = member.getKey();
                        var entry = bundle.getEntry(name + "/" + filename);
                        if (entry == null || entry.isDirectory() || entry.getSize() > limit) {
                            throw new IOException("Missing or oversized EasyTier runtime file");
                        }
                        Path target = staging.resolve(filename);
                        try (var stream = bundle.getInputStream(entry)) {
                            copyVerified(stream, target, member.getValue(), limit, "file");
                        }
                        if (executable) Files.setPosixFilePermissions(target, PosixFilePermissions.fromString("rwx------"));
                    }
                }
                if (!Files.exists(installed, LinkOption.NOFOLLOW_LINKS)) Files.createDirectory(installed);
                if (!Files.isDirectory(installed, LinkOption.NOFOLLOW_LINKS)) {
                    throw new IOException("Invalid EasyTier runtime directory");
                }
                for (String filename : asset.files().keySet()) {
                    Files.move(staging.resolve(filename), installed.resolve(filename), StandardCopyOption.ATOMIC_MOVE,
                            StandardCopyOption.REPLACE_EXISTING);
                }
                return installed;
            } finally {
                try (var paths = Files.walk(staging)) {
                    for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
                }
            }
        }
    }

    private static FileLock waitForLock(FileChannel channel) throws IOException, InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(180);
        do {
            try {
                FileLock lock = channel.tryLock();
                if (lock != null) return lock;
            } catch (java.nio.channels.OverlappingFileLockException ignored) {
                // Another thread in the same JVM owns the platform lock.
            }
            Thread.sleep(100);
        } while (System.nanoTime() < deadline);
        throw new IllegalArgumentException("EasyTier runtime is being installed by another process");
    }

    private static boolean verified(Path installed, Asset asset) throws IOException {
        if (!Files.isDirectory(installed, LinkOption.NOFOLLOW_LINKS)) return false;
        for (var member : asset.files().entrySet()) {
            Path path = installed.resolve(member.getKey());
            if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) return false;
            var sum = digest();
            try (var stream = new java.security.DigestInputStream(Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS), sum)) {
                stream.transferTo(java.io.OutputStream.nullOutputStream());
            }
            if (!member.getValue().equals(HexFormat.of().formatHex(sum.digest()))) return false;
        }
        return true;
    }

    private static void fetch(ArchiveSource archive, Path target, String checksum, int limit)
            throws IOException, InterruptedException {
        for (int attempt = 1; ; attempt++) {
            try (var stream = archive.open()) {
                copyVerified(stream, target, checksum, limit, "archive");
                return;
            } catch (IOException error) {
                if (attempt == 3 || Thread.currentThread().isInterrupted()) throw error;
                Files.deleteIfExists(target);
                Thread.sleep(attempt * 1000L);
            }
        }
    }

    private static MessageDigest digest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException(error);
        }
    }

    private static void copyVerified(InputStream input, Path target, String checksum, int limit, String kind)
            throws IOException {
        MessageDigest hash = digest();
        long count = 0;
        try (var out = Files.newOutputStream(target, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            byte[] bytes = new byte[128 * 1024];
            for (int size; (size = input.read(bytes)) != -1;) {
                if (Thread.currentThread().isInterrupted()) throw new InterruptedIOException();
                count += size;
                if (count > limit) throw new IllegalArgumentException("EasyTier runtime " + kind + " exceeds the download limit");
                hash.update(bytes, 0, size);
                out.write(bytes, 0, size);
            }
        }
        if (!checksum.equals(HexFormat.of().formatHex(hash.digest()))) {
            throw new IllegalArgumentException("EasyTier runtime " + kind + " SHA-256 verification failed");
        }
    }

    private static String env(String name) {
        String value = System.getenv(name.toLowerCase(Locale.ROOT));
        return value != null ? value : System.getenv(name.toUpperCase(Locale.ROOT));
    }

    private static boolean bypass(URI destination) {
        String excludes = env("no_proxy");
        if (excludes == null) return false;
        int port = destination.getPort() < 0 ? 443 : destination.getPort();
        String hostname = destination.getHost().toLowerCase(Locale.ROOT);
        for (String entry : excludes.toLowerCase(Locale.ROOT).split(",")) {
            entry = entry.strip();
            if (entry.equals("*")) return true;
            int colon = entry.indexOf(':');
            if (colon >= 0) {
                if (!entry.substring(colon + 1).equals(Integer.toString(port))) continue;
                entry = entry.substring(0, colon);
            }
            if (entry.startsWith(".")) entry = entry.substring(1);
            if (hostname.equals(entry) || hostname.endsWith("." + entry)) return true;
        }
        return false;
    }

    private static HttpURLConnection connection(URI uri) throws IOException {
        String optionalProxy = env("https_proxy");
        if (optionalProxy == null || optionalProxy.isBlank()) optionalProxy = env("all_proxy");
        if (bypass(uri)) return (HttpURLConnection) uri.toURL().openConnection(Proxy.NO_PROXY);
        if (optionalProxy == null || optionalProxy.isBlank()) return (HttpURLConnection) uri.toURL().openConnection();
        URI route = URI.create(optionalProxy.contains("://") ? optionalProxy : "http://" + optionalProxy);
        if (route.getHost() == null) throw new IOException("Invalid proxy configuration");
        int port = route.getPort() < 0 ? (route.getScheme().equals("https") ? 443 : 80) : route.getPort();
        Proxy proxy = new Proxy(Proxy.Type.HTTP, InetSocketAddress.createUnresolved(route.getHost(), port));
        var connection = (HttpURLConnection) uri.toURL().openConnection(proxy);
        String user = route.getUserInfo();
        if (user != null) {
            String[] login = user.split(":", 2);
            connection.setAuthenticator(new Authenticator() {
                @Override protected PasswordAuthentication getPasswordAuthentication() {
                    if (getRequestorType() != RequestorType.PROXY) return null;
                    return new PasswordAuthentication(login[0], (login.length == 2 ? login[1] : "").toCharArray());
                }
            });
        }
        return connection;
    }

    private static InputStream openArchive(URI address) throws IOException {
        for (int redirects = 0; redirects < 8; redirects++) {
            if (!"https".equalsIgnoreCase(address.getScheme()) || address.getHost() == null || address.getUserInfo() != null) {
                throw new IOException("Invalid EasyTier release redirect");
            }
            var connection = connection(address);
            connection.setConnectTimeout(30000);
            connection.setReadTimeout(30000);
            connection.setInstanceFollowRedirects(false);
            int status = connection.getResponseCode();
            if (status == 200) return connection.getInputStream();
            String next = connection.getHeaderField("Location");
            connection.disconnect();
            if (!Set.of(301, 302, 303, 307, 308).contains(status) || next == null) {
                throw new SocketException("EasyTier release component request failed");
            }
            address = address.resolve(next);
        }
        throw new IOException("Too many EasyTier release redirects");
    }
}
