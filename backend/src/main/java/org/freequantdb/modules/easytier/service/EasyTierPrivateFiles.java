package org.freequantdb.modules.easytier.service;

import com.sun.jna.Library;
import com.sun.jna.Memory;
import com.sun.jna.Native;
import com.sun.jna.Pointer;
import com.sun.jna.WString;
import com.sun.jna.ptr.IntByReference;
import com.sun.jna.win32.StdCallLibrary;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Base64;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

final class EasyTierPrivateFiles {
    static final boolean WINDOWS = System.getProperty("os.name").toLowerCase(Locale.ROOT).startsWith("windows");
    private static final LinkOption NOFOLLOW = LinkOption.NOFOLLOW_LINKS;
    private static final int REPARSE = 0x400, DIRECTORY = 0x10;

    private EasyTierPrivateFiles() {}

    static void directory(Path path) throws IOException {
        if (WINDOWS) {
            int attributes = windowsAttributes(path);
            if ((attributes & REPARSE) != 0 || (attributes & DIRECTORY) == 0) throw requiredDirectory();
        } else if (!Files.readAttributes(path, BasicFileAttributes.class, NOFOLLOW).isDirectory()) throw requiredDirectory();
    }

    static void regular(Path path) throws IOException {
        if (WINDOWS) {
            if ((windowsAttributes(path) & (REPARSE | DIRECTORY)) != 0) throw requiredFile();
        } else if (!Files.readAttributes(path, BasicFileAttributes.class, NOFOLLOW).isRegularFile()) throw requiredFile();
    }

    static byte[] read(Path path, int limit, boolean privateFile, boolean local) throws IOException {
        if (WINDOWS) {
            if (local) {
                localWindowsPath(path);
                parents(path.getParent(), false);
            }
            return readWindows(path, limit);
        }
        return readLinux(path, limit, privateFile, privateFile);
    }

    static byte[] readLinux(Path path, int limit, boolean privateFile, boolean requireOwner) throws IOException {
        regular(path);
        var libc = Linux.INSTANCE;
        // O_NOFOLLOW is architecture-specific on Linux ARM64. Nonblocking open
        // is required so a substituted pipe cannot hold the management lock.
        String arch = System.getProperty("os.arch");
        boolean arm = arch.equals("aarch64") || arch.equals("arm64");
        int descriptor = libc.open(path.toString(), 04000 | (arm ? 0100000 : 0400000));
        if (descriptor < 0) throw new IOException("Could not open EasyTier file");
        try {
            var fileInfo = Files.readAttributes(Path.of("/proc/self/fd", Integer.toString(descriptor)), "unix:mode,uid,size,ino,dev");
            var pathInfo = Files.readAttributes(path, "unix:mode,uid,size,ino,dev", NOFOLLOW);
            int mode = (int) fileInfo.get("mode");
            if ((mode & 0170000) != 0100000 || !fileInfo.get("ino").equals(pathInfo.get("ino"))
                    || !fileInfo.get("dev").equals(pathInfo.get("dev"))) throw requiredFile();
            if (privateFile && ((mode & 077) != 0 || (requireOwner && (int) fileInfo.get("uid") != libc.geteuid()))) {
                throw new IOException("EasyTier credentials require a private regular file");
            }
            if ((long) fileInfo.get("size") > limit) throw tooLarge();
            var out = new ByteArrayOutputStream();
            byte[] bytes = new byte[Math.min(limit + 1, 64 * 1024)];
            while (out.size() <= limit) {
                long size = libc.read(descriptor, bytes, Math.min(bytes.length, limit + 1 - out.size()));
                if (size < 0) throw new IOException("Could not read EasyTier file");
                if (size == 0) return out.toByteArray();
                out.write(bytes, 0, (int) size);
            }
            throw tooLarge();
        } finally {
            libc.close(descriptor);
        }
    }

    static void secure(Path path) throws IOException, InterruptedException {
        if (WINDOWS) {
            localWindowsPath(path);
            parents(path, true);
            windowsPrivateDirectory(path);
            parents(path, false);
        } else {
            directory(path.getParent().getParent());
            for (Path part : new Path[] {path.getParent(), path}) {
                try {
                    Files.createDirectory(part, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
                } catch (FileAlreadyExistsException ignored) {
                    // Existing directories must still have the requested owner and mode.
                }
                directory(part);
                var info = Files.readAttributes(part, "unix:mode,uid", NOFOLLOW);
                if (((int) info.get("mode") & 077) != 0 || (int) info.get("uid") != Linux.INSTANCE.geteuid()) {
                    throw new IllegalArgumentException("组网凭据目录必须为当前用户私有目录。");
                }
            }
        }
    }

    static void write(Path path, byte[] contents, boolean immutable) throws IOException {
        Path temporary = Files.createTempFile(path.getParent(), ".fqdb-easytier-", "");
        try {
            try (var output = java.nio.channels.FileChannel.open(temporary, java.nio.file.StandardOpenOption.WRITE)) {
                var bytes = java.nio.ByteBuffer.wrap(contents);
                while (bytes.hasRemaining()) output.write(bytes);
                output.force(true);
            }
            if (immutable) Files.createLink(path, temporary);
            else Files.move(temporary, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    private static void parents(Path path, boolean allowMissing) throws IOException {
        Path current = path.getRoot();
        directory(current);
        for (Path name : path) {
            current = current.resolve(name);
            try {
                directory(current);
            } catch (NoSuchFileException error) {
                if (!allowMissing) throw error;
            }
        }
    }

    private static void localWindowsPath(Path path) throws IOException {
        if (!path.isAbsolute() || path.toString().startsWith("\\\\")
                || path.getRoot() == null || Windows.INSTANCE.GetDriveTypeW(new WString(path.getRoot().toString())) == 4) {
            throw new IOException("EasyTier credentials require a local drive");
        }
    }

    private static void windowsPrivateDirectory(Path path) throws IOException, InterruptedException {
        byte[] script;
        try (var resource = EasyTierPrivateFiles.class.getResourceAsStream("/org/freequantdb/core/network/easytier-windows-private.ps1")) {
            if (resource == null) throw new IOException("Missing EasyTier directory permission script");
            script = new String(resource.readAllBytes(), StandardCharsets.UTF_8).getBytes(StandardCharsets.UTF_16LE);
        }
        var powershell = Path.of(System.getenv("SystemRoot"), "System32", "WindowsPowerShell", "v1.0", "powershell.exe");
        var command = new ProcessBuilder(powershell.toString(), "-NoLogo", "-NoProfile", "-NonInteractive", "-EncodedCommand",
                Base64.getEncoder().encodeToString(script))
                .redirectError(ProcessBuilder.Redirect.DISCARD).redirectOutput(ProcessBuilder.Redirect.DISCARD);
        command.environment().put("FQDB_EASYTIER_HOST_DIRECTORY", path.toString());
        Process process = command.start();
        try {
            process.getOutputStream().close();
            if (!process.waitFor(15, TimeUnit.SECONDS) || process.exitValue() != 0) {
                throw new IOException("Unable to verify Windows EasyTier directory permissions");
            }
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }

    private static int windowsAttributes(Path path) throws IOException {
        int attributes = Windows.INSTANCE.GetFileAttributesW(wide(path));
        if (attributes == -1) throw windowsError(path, Native.getLastError());
        return attributes;
    }

    private static byte[] readWindows(Path path, int limit) throws IOException {
        var api = Windows.INSTANCE;
        Pointer handle = api.CreateFileW(wide(path), 0x80000000, 7, null, 3, 0x00200000, null);
        if (handle == null || Pointer.nativeValue(handle) == -1) throw windowsError(path, Native.getLastError());
        try (var info = new Memory(52)) {
            if (!api.GetFileInformationByHandle(handle, info)) throw windowsError(path, Native.getLastError());
            if ((info.getInt(0) & (REPARSE | DIRECTORY)) != 0 || api.GetFileType(handle) != 1) throw requiredFile();
            long size = ((long) info.getInt(32) << 32) | Integer.toUnsignedLong(info.getInt(36));
            if (size < 0 || size > limit) throw tooLarge();
            var out = new ByteArrayOutputStream();
            byte[] bytes = new byte[Math.min(limit + 1, 64 * 1024)];
            var read = new IntByReference();
            while (out.size() <= limit) {
                if (!api.ReadFile(handle, bytes, Math.min(bytes.length, limit + 1 - out.size()), read, null)) {
                    throw windowsError(path, Native.getLastError());
                }
                if (read.getValue() == 0) return out.toByteArray();
                out.write(bytes, 0, read.getValue());
            }
            throw tooLarge();
        } finally {
            api.CloseHandle(handle);
        }
    }

    private static WString wide(Path path) {
        String text = path.toString();
        if (text.startsWith("\\\\?\\")) return new WString(text);
        return new WString(text.startsWith("\\\\") ? "\\\\?\\UNC\\" + text.substring(2) : "\\\\?\\" + text);
    }

    private static IOException windowsError(Path path, int code) {
        return code == 2 || code == 3 ? new NoSuchFileException(path.toString()) : new IOException("EasyTier file access failed");
    }

    private static IOException tooLarge() { return new IOException("EasyTier file exceeds its configured size limit"); }
    private static IOException requiredFile() { return new IOException("EasyTier requires a regular file"); }
    private static IOException requiredDirectory() { return new IOException("EasyTier requires a regular directory"); }

    public interface Linux extends Library {
        Linux INSTANCE = Native.load("c", Linux.class);
        int open(String path, int flags);
        long read(int fd, byte[] buffer, long length);
        int close(int fd);
        int geteuid();
    }

    public interface Windows extends StdCallLibrary {
        Windows INSTANCE = Native.load("kernel32", Windows.class);
        int GetDriveTypeW(WString root);
        int GetFileType(Pointer handle);
        int GetFileAttributesW(WString path);
        Pointer CreateFileW(WString path, int access, int share, Pointer attrs, int disposal, int flags, Pointer template);
        boolean GetFileInformationByHandle(Pointer handle, Pointer info);
        boolean ReadFile(Pointer handle, byte[] bytes, int count, IntByReference read, Pointer overlapped);
        boolean CloseHandle(Pointer handle);
    }
}
