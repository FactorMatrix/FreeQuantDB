package org.freequantdb.infrastructure.filesystem;

import com.sun.jna.Native;
import com.sun.jna.Pointer;
import com.sun.jna.Structure;
import com.sun.jna.WString;
import com.sun.jna.win32.StdCallLibrary;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Observe package names without following symlinks or Windows reparse points. */
public final class LocalFileEvidence {
    private static final boolean WINDOWS = System.getProperty("os.name").startsWith("Windows");
    private static final LinkOption NO_FOLLOW = LinkOption.NOFOLLOW_LINKS;

    private LocalFileEvidence() {}

    /**
     * Compare two nanosecond modification timestamps allowing for SMB3/CIFS 100 ns FILETIME
     * quantization (e.g. Linux ext4 1 ns precision vs Samba 100 ns truncation) while still
     * rejecting any real file modification.
     */
    public static boolean sameMtime(long a, long b) {
        if (a == b) return true;
        if (a == Long.MIN_VALUE || b == Long.MIN_VALUE) return false;
        return Math.abs(a - b) < 100L;
    }

    /** Null-safe variant of {@link #sameMtime(long, long)} for deserialized JSON/SQLite numbers. */
    public static boolean sameMtimeValues(Object a, Object b) {
        return a instanceof Number x && b instanceof Number y && sameMtime(x.longValue(), y.longValue());
    }

    public static Path checked(Path root, String relative) throws IOException {
        if (relative.isEmpty() || relative.contains("\\") || relative.contains(":"))
            throw new IllegalArgumentException("无效的本地文件路径。");
        Path path = root;
        for (String part : relative.split("/", -1)) {
            if (part.isEmpty() || part.equals(".") || part.equals(".."))
                throw new IllegalArgumentException("无效的本地文件路径。");
            path = path.resolve(part);
            if (WINDOWS ? Windows.reparse(path) : Files.isSymbolicLink(path))
                throw new IllegalArgumentException("不能删除链接或重解析点中的本地文件。");
        }
        return path;
    }

    /** Resolve a published file for reading, including links that stay within the configured root. */
    public static Path readable(Path root, String relative) throws IOException {
        if (relative == null || relative.isEmpty() || relative.contains("\\") || relative.contains(":"))
            throw new IllegalArgumentException("无效的本地文件路径。");
        Path candidate = root;
        for (String part : relative.split("/", -1)) {
            if (part.isEmpty() || part.equals(".") || part.equals(".."))
                throw new IllegalArgumentException("无效的本地文件路径。");
            candidate = candidate.resolve(part);
        }
        Path real;
        try {
            real = candidate.toRealPath();
        } catch (NoSuchFileException missing) {
            for (Path ancestor = candidate; !ancestor.equals(root); ancestor = ancestor.getParent()) {
                if (Files.isSymbolicLink(ancestor)) {
                    Path target = ancestor.resolveSibling(Files.readSymbolicLink(ancestor)).normalize();
                    if (!target.startsWith(root)) throw new IllegalArgumentException("本地路径超出数据目录。");
                }
                if (Files.exists(ancestor) && !ancestor.toRealPath().startsWith(root))
                    throw new IllegalArgumentException("本地路径超出数据目录。");
            }
            throw missing;
        }
        if (!real.startsWith(root)) throw new IllegalArgumentException("本地路径超出数据目录。");
        return real;
    }

    public static List<Number> stamp(Path file) throws IOException {
        try {
            if (WINDOWS) return Windows.stamp(file, false);
            var attributes = Files.readAttributes(file, "unix:dev,ino,size,lastModifiedTime,ctime,mode", NO_FOLLOW);
            int mode = (Integer) attributes.get("mode");
            if ((mode & 0170000) != 0100000) throw notRegular();
            return List.of((Number) attributes.get("dev"), unsigned((Long) attributes.get("ino")),
                    (Number) attributes.get("size"), ((FileTime) attributes.get("lastModifiedTime")).to(TimeUnit.NANOSECONDS),
                    ((FileTime) attributes.get("ctime")).to(TimeUnit.NANOSECONDS));
        } catch (NoSuchFileException error) {
            return null;
        }
    }

    public static List<Number> directoryIdentity(Path directory) throws IOException {
        if (WINDOWS) return Windows.stamp(directory, true).subList(0, 2);
        var attributes = Files.readAttributes(directory, "unix:dev,ino,mode", NO_FOLLOW);
        if (((Integer) attributes.get("mode") & 0170000) != 0040000)
            throw new IOException("Expected data directory: " + directory);
        return List.of((Number) attributes.get("dev"), unsigned((Long) attributes.get("ino")));
    }

    public static final class NotRegular extends IllegalArgumentException {
        NotRegular() { super("本地删除只支持普通文件。"); }
    }

    private static NotRegular notRegular() { return new NotRegular(); }

    private static Number unsigned(long value) {
        return value >= 0 ? Long.valueOf(value) : new BigInteger(Long.toUnsignedString(value));
    }

    private static final class Windows {
        private static final int REPARSE = 0x400;
        private static final int DIRECTORY = 0x10;
        private static final long FILETIME_UNIX_EPOCH = 116_444_736_000_000_000L;

        public interface Kernel extends StdCallLibrary {
            Kernel INSTANCE = Native.load("kernel32", Kernel.class);
            int GetFileAttributesW(WString path);
            Pointer CreateFileW(WString path, int access, int share, Pointer attributes,
                                int disposition, int flags, Pointer template);
            boolean GetFileInformationByHandle(Pointer handle, Info info);
            boolean CloseHandle(Pointer handle);
        }

        private static boolean reparse(Path path) throws IOException {
            int attributes = Kernel.INSTANCE.GetFileAttributesW(wide(path));
            if (attributes != -1) return (attributes & REPARSE) != 0;
            int error = Native.getLastError();
            if (error == 2 || error == 3) return false;
            throw fileError(path, error);
        }

        private static List<Number> stamp(Path path, boolean directory) throws IOException {
            // Open the final name itself with an attribute-only handle, even if it became a link.
            Pointer handle = Kernel.INSTANCE.CreateFileW(wide(path), 0, 7, null, 3, 0x02200000, null);
            if (Pointer.nativeValue(handle) == -1L || handle == null)
                throw fileError(path, Native.getLastError());
            try {
                var info = new Info();
                if (!Kernel.INSTANCE.GetFileInformationByHandle(handle, info))
                    throw fileError(path, Native.getLastError());
                if (directory && (info.attributes & (DIRECTORY | REPARSE)) != DIRECTORY)
                    throw new IOException("Expected data directory: " + path);
                if (!directory && (info.attributes & (DIRECTORY | REPARSE)) != 0) throw notRegular();
                return List.of(Integer.toUnsignedLong(info.volume), unsigned(join(info.indexHigh, info.indexLow)),
                        join(info.sizeHigh, info.sizeLow), nanos(info.writeHigh, info.writeLow),
                        nanos(info.createdHigh, info.createdLow));
            } finally {
                Kernel.INSTANCE.CloseHandle(handle);
            }
        }

        private static IOException fileError(Path path, int error) {
            if (error == 2 || error == 3) return new NoSuchFileException(path.toString());
            if (error == 5 || error == 32) return new AccessDeniedException(path.toString());
            return new IOException("Unable to inspect " + path + " (Windows error " + error + ")");
        }

        private static WString wide(Path path) {
            String name = path.toString();
            if (name.startsWith("\\\\?\\")) return new WString(name);
            return new WString(name.startsWith("\\\\") ? "\\\\?\\UNC\\" + name.substring(2) : "\\\\?\\" + name);
        }

        private static long join(int high, int low) {
            return ((long) high << 32) | Integer.toUnsignedLong(low);
        }

        private static long nanos(int high, int low) {
            return (join(high, low) - FILETIME_UNIX_EPOCH) * 100;
        }
    }

    @Structure.FieldOrder({"attributes", "createdLow", "createdHigh", "accessLow", "accessHigh", "writeLow",
            "writeHigh", "volume", "sizeHigh", "sizeLow", "links", "indexHigh", "indexLow"})
    public static class Info extends Structure {
        public int attributes, createdLow, createdHigh, accessLow, accessHigh, writeLow, writeHigh;
        public int volume, sizeHigh, sizeLow, links, indexHigh, indexLow;
    }
}
