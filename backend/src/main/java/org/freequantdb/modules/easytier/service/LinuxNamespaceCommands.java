package org.freequantdb.modules.easytier.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Linux command and bounded pipe operations used by an isolated EasyTier namespace. */
final class LinuxNamespaceCommands {
    private static final int OUTPUT_LIMIT = 16 * 1024 * 1024;

    private LinuxNamespaceCommands() {}

    static List<String> natArguments(String unshare, String slirp, Path namespace) {
        return List.of(unshare, "--mount", "--propagation", "private", "--", "/bin/sh", "-c",
                "exec 3<&0 4>&1; exec \"$@\" </dev/null >/dev/null", "fqdb-slirp",
                slirp, "--configure", "--disable-host-loopback", "--enable-sandbox", "--enable-seccomp",
                "--netns-type=path", "--ready-fd=4", "--exit-fd=3", namespace.toString(), "fqdbwan0");
    }

    static String stamp(Path path) throws IOException {
        var attrs = Files.readAttributes(path, "unix:dev,ino", LinkOption.NOFOLLOW_LINKS);
        return Long.toUnsignedString(((Number) attrs.get("dev")).longValue()) + ":"
                + Long.toUnsignedString(((Number) attrs.get("ino")).longValue());
    }

    static boolean matches(Path path, String identity) throws IOException {
        if (path == null || identity == null) return false;
        try {
            return identity.equals(stamp(path));
        } catch (java.nio.file.NoSuchFileException missing) {
            return false;
        }
    }

    static void readReady(Process process, String message) throws IOException, InterruptedException {
        var reader = new FutureTask<>(() -> process.getInputStream().read());
        var thread = new Thread(reader, "fqdb-easytier-ready");
        thread.setDaemon(true);
        thread.start();
        try {
            if (reader.get(10, TimeUnit.SECONDS) != '1') throw new IOException(message);
            process.getInputStream().close();
        } catch (ExecutionException | TimeoutException error) {
            throw new IOException(message, error);
        }
    }

    static void terminate(Process process, int timeout) throws InterruptedException {
        if (process == null || !process.isAlive()) return;
        process.destroy();
        try {
            if (!process.waitFor(timeout, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                process.waitFor(timeout, TimeUnit.SECONDS);
            }
        } catch (InterruptedException error) {
            process.destroyForcibly();
            throw error;
        }
    }

    static String command(List<String> argv, String input, int seconds) throws IOException, InterruptedException {
        Process child = new ProcessBuilder(argv).start();
        var read = drain(child.getInputStream());
        var errors = drain(child.getErrorStream());
        var send = new FutureTask<Void>(() -> {
            try (var stdin = child.getOutputStream()) {
                if (input != null) stdin.write(input.getBytes(StandardCharsets.UTF_8));
            }
            return null;
        });
        startIo(send);
        try {
            if (!child.waitFor(seconds, TimeUnit.SECONDS)) throw new IOException("Linux EasyTier command timed out");
            byte[] bytes = read.get(2, TimeUnit.SECONDS);
            byte[] error = errors.get(2, TimeUnit.SECONDS);
            if (bytes.length > OUTPUT_LIMIT) throw new IOException("Linux EasyTier command output limit exceeded");
            if (child.exitValue() != 0) {
                throw new IOException(Path.of(argv.get(0)).getFileName() + " failed: "
                        + new String(error, StandardCharsets.UTF_8).strip());
            }
            send.get(2, TimeUnit.SECONDS);
            return new String(bytes, StandardCharsets.UTF_8);
        } catch (ExecutionException | TimeoutException error) {
            throw new IOException("Could not read Linux EasyTier command output", error);
        } finally {
            if (child.isAlive()) child.destroyForcibly();
            child.getInputStream().close();
            child.getErrorStream().close();
        }
    }

    private static FutureTask<byte[]> drain(java.io.InputStream stream) {
        var result = new FutureTask<>(() -> stream.readNBytes(OUTPUT_LIMIT + 1));
        startIo(result);
        return result;
    }

    static void startIo(FutureTask<?> result) {
        var reader = new Thread(result, "fqdb-easytier-namespace-io");
        reader.setDaemon(true);
        reader.start();
    }
}
