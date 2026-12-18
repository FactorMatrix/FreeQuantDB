package org.freequantdb.modules.easytier.service;

import com.sun.jna.Library;
import com.sun.jna.Native;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SecureDirectoryStream;
import java.nio.file.attribute.BasicFileAttributeView;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;


/** Independent Linux cleanup process. Its input pipe is owned only by Spring. */
public final class EasyTierCrashReaper {
    public static final String ENTRYPOINT = "--fqdb-easytier-reaper";
    private static final LinkOption NO_FOLLOW = LinkOption.NOFOLLOW_LINKS;

    private EasyTierCrashReaper() {}

    static Process launch(Map<String, String> tools, String name, String namespace, String resolver, Path state, String identity)
            throws IOException {
        Path java = Path.of(System.getProperty("java.home"), "bin", "java");
        Path archive = Path.of(System.getProperty("java.class.path")).toAbsolutePath();
        if (!Files.isRegularFile(archive) || !archive.getFileName().toString().endsWith(".jar")) {
            throw new IOException("The EasyTier cleanup process requires the packaged Spring core");
        }
        var child = new ProcessBuilder(tools.get("setsid"), java.toString(), "-Xms8m", "-Xmx48m", "-XX:+UseSerialGC",
                "-XX:TieredStopAtLevel=1", "-XX:+ExitOnOutOfMemoryError",
                "-jar", archive.toString(), ENTRYPOINT, name, namespace, resolver, state.toString(), identity,
                tools.get("ip"), tools.get("nsenter"), tools.get("nft"))
                .redirectError(ProcessBuilder.Redirect.DISCARD);
        child.environment().keySet().removeAll(List.of("JAVA_TOOL_OPTIONS", "_JAVA_OPTIONS", "JDK_JAVA_OPTIONS", "CLASSPATH"));
        return child.start();
    }

    public static int run(String[] args) {
        if (!"Linux".equals(System.getProperty("os.name")) || args.length != 9 || Linux.INSTANCE.geteuid() != 0) return 1;
        try {
            String name = args[1];
            Path state = Path.of(args[4]);
            if (!name.matches("fqdb-et-[0-9a-f]{16}") || !Path.of("/run").equals(state.getParent())
                    || !state.getFileName().toString().matches("fqdb-et-[a-zA-Z0-9_-]+")) return 1;
            String ip = command(args[6], "ip");
            String nsenter = command(args[7], "nsenter");
            String nft = command(args[8], "nft");
            try (var namespace = Pinned.open(Path.of("/run/netns", name), args[2], false);
                 var resolver = Pinned.open(Path.of("/etc/netns", name), args[3], true);
                 var runtime = Pinned.open(state, args[5], true)) {
                resolver.requirePrivateRoot();
                runtime.requirePrivateRoot();
                try (var resolverStream = resolver.stream(); var runtimeStream = runtime.stream()) {
                    // The cleanup child must be able to open the actual pinned
                    // namespace FD under this host's procfs and setns policy.
                    if (invoke(List.of(nsenter, "--net=" + namespace.descriptor, "--", "/bin/true"), null) != 0) {
                        return 1;
                    }
                    System.out.write('1');
                    System.out.flush();
                    // A write failure does not stop cleanup. The supervisor might have
                    // died during registration. Its sole stdin writer will also be closed.
                    try {
                        System.in.read();
                    } catch (IOException detached) {
                        // The supervising connection has already failed.
                    }
                    return cleanup(name, ip, nsenter, nft, namespace, resolver, resolverStream, runtime, runtimeStream);
                }
            }
        } catch (IOException | RuntimeException error) {
            return 1;
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            return 1;
        }
    }

    private static String command(String value, String name) throws IOException {
        Path path = Path.of(value);
        if (!path.isAbsolute() || !path.getFileName().toString().equals(name) || !Files.isExecutable(path)) {
            throw new IOException("Invalid EasyTier cleanup command");
        }
        return path.toString();
    }

    private static int cleanup(String name, String ip, String nsenter, String nft, Pinned namespace,
                               Pinned resolver, SecureDirectoryStream<Path> resolverStream,
                               Pinned runtime, SecureDirectoryStream<Path> runtimeStream) throws InterruptedException {
        boolean failed = false;
        // nsenter opens this descriptor itself. The helper retains it until
        // every command has exited, even if the original namespace name moved.
        String net = "--net=" + namespace.descriptor;
        try {
            if (invoke(List.of(nsenter, net, "--", nft, "list", "table", "inet", "fqdb_easytier"), null) == 0) {
                failed = invoke(List.of(nsenter, net, "--", nft, "-f", "-"), EasyTierNamespace.REVOKE) != 0;
            }
        } catch (IOException error) {
            failed = true;
        }
        try {
            if (namespace.matches()) failed |= invoke(List.of(ip, "netns", "del", name), null) != 0;
        } catch (IOException error) {
            failed = true;
        }
        try {
            resolver.remove(resolverStream);
        } catch (IOException error) {
            failed = true;
        }
        try {
            runtime.remove(runtimeStream);
        } catch (IOException error) {
            failed = true;
        }
        return failed ? 1 : 0;
    }

    private static int invoke(List<String> command, String input) throws IOException, InterruptedException {
        Process child = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.DISCARD)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
        try {
            try (var stdin = child.getOutputStream()) {
                if (input != null) stdin.write(input.getBytes(StandardCharsets.US_ASCII));
            }
            if (!child.waitFor(5, TimeUnit.SECONDS)) throw new IOException("EasyTier cleanup command timed out");
            return child.exitValue();
        } finally {
            if (child.isAlive()) child.destroyForcibly();
        }
    }

    static final class Pinned implements AutoCloseable {
        final Path name;
        final Path descriptor;
        final String identity;
        final int fd;

        private Pinned(Path name, String identity, int fd) {
            this.name = name;
            this.identity = identity;
            this.fd = fd;
            descriptor = Path.of("/proc", Long.toString(ProcessHandle.current().pid()), "fd", Integer.toString(fd));
        }

        static Pinned open(Path name, String identity, boolean directory) throws IOException {
            String arch = System.getProperty("os.arch");
            boolean arm = arch.equals("aarch64") || arch.equals("arm64");
            int noFollow = arm ? 0100000 : 0400000;
            int dirFlag = arm ? 040000 : 0200000;
            int descriptor = Linux.INSTANCE.open(name.toString(), 02000000 | 04000 | noFollow | (directory ? dirFlag : 0));
            if (descriptor < 0) throw new IOException("Could not pin the EasyTier cleanup path");
            var pinned = new Pinned(name, identity, descriptor);
            try {
                if (!pinned.matches()) throw new IOException("EasyTier runtime changed before cleanup registration");
                return pinned;
            } catch (IOException | RuntimeException error) {
                pinned.close();
                throw error;
            }
        }

        boolean matches() throws IOException {
            var attrs = Files.readAttributes(descriptor, "unix:dev,ino");
            String observed = Long.toUnsignedString(((Number) attrs.get("dev")).longValue()) + ":"
                    + Long.toUnsignedString(((Number) attrs.get("ino")).longValue());
            return identity.equals(observed) && LinuxNamespaceCommands.matches(name, identity);
        }

        void requirePrivateRoot() throws IOException {
            var attrs = Files.readAttributes(descriptor, "unix:uid,mode");
            int mode = (int) attrs.get("mode");
            if ((int) attrs.get("uid") != 0 || (mode & 0170000) != 0040000 || (mode & 022) != 0) {
                throw new IOException("EasyTier cleanup requires a private administrator-owned directory");
            }
        }

        SecureDirectoryStream<Path> stream() throws IOException {
            var opened = Files.newDirectoryStream(descriptor);
            if (opened instanceof SecureDirectoryStream<Path> secure) return secure;
            opened.close();
            throw new IOException("EasyTier cleanup requires descriptor relative directory operations");
        }

        void remove(SecureDirectoryStream<Path> stream) throws IOException {
            if (!matches()) return;
            removeContents(stream);
            if (matches()) Files.deleteIfExists(name);
        }

        private static void removeContents(SecureDirectoryStream<Path> stream) throws IOException {
            for (Path entry : stream) {
                Path basename = entry.getFileName();
                try {
                    var attrs = stream.getFileAttributeView(basename, BasicFileAttributeView.class, NO_FOLLOW).readAttributes();
                    if (attrs.isDirectory()) {
                        try (var child = stream.newDirectoryStream(basename, NO_FOLLOW)) {
                            removeContents(child);
                        }
                        stream.deleteDirectory(basename);
                    } else {
                        stream.deleteFile(basename);
                    }
                } catch (NoSuchFileException vanished) {
                    // Do not reopen or follow a replacement path.
                }
            }
        }

        @Override public void close() {
            Linux.INSTANCE.close(fd);
        }
    }

    public interface Linux extends Library {
        Linux INSTANCE = Native.load("c", Linux.class);
        int open(String path, int flags);
        int close(int fd);
        int geteuid();
    }
}
