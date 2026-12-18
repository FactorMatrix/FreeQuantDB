package org.freequantdb.infrastructure.sqlite;

import com.sun.jna.Library;
import com.sun.jna.Native;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.LinkOption;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.TimeUnit;

/** The same file locks as Python filelock: BSD flock on POSIX and a one-byte region on Windows. */
public final class RootFileLock implements AutoCloseable {
    private static final boolean WINDOWS = System.getProperty("os.name").startsWith("Windows");

    public interface Posix extends Library {
        Posix LIB = Native.load("c", Posix.class);
        int open(String path, int flags, int mode);
        int flock(int fd, int operation);
        int close(int fd);
    }

    private final int fd;
    private final FileChannel channel;
    private final FileLock lock;

    private RootFileLock(int fd, FileChannel channel, FileLock lock) {
        this.fd = fd; this.channel = channel; this.lock = lock;
    }

    public static RootFileLock acquire(Path path) throws IOException {
        return acquire(path, 30);
    }

    public static final class Busy extends IOException {
        Busy() { super("Timed out waiting for the data root lock"); }
    }

    public static RootFileLock acquire(Path path, int seconds) throws IOException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        if (WINDOWS) {
            var channel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS,
                    com.sun.nio.file.ExtendedOpenOption.NOSHARE_DELETE);
            try {
                while (true) {
                    try {
                        var lock = channel.tryLock(0, 1, false);
                        if (lock != null) return new RootFileLock(-1, channel, lock);
                    } catch (OverlappingFileLockException ignored) {}
                    pause(deadline);
                }
            } catch (IOException | RuntimeException failure) { channel.close(); throw failure; }
        }
        boolean arm = System.getProperty("os.arch").matches("aarch64|arm64");
        int noFollow = arm ? 0100000 : 0400000;
        int fd = Posix.LIB.open(path.toString(), 02 | 0100 | noFollow | 02000000, 0644);
        if (fd < 0) throw new IOException("Could not open the data root lock " + path);
        try {
            while (Posix.LIB.flock(fd, 2 | 4) != 0) {
                int error = Native.getLastError();
                if (error != 11 && error != 4) throw new IOException("Could not acquire the data root lock " + path);
                pause(deadline);
            }
            Path opened = Path.of("/proc/self/fd", Integer.toString(fd));
            if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) || !Files.isSameFile(path, opened))
                throw new IOException("Data root lock has been replaced: " + path);
            return new RootFileLock(fd, null, null);
        } catch (IOException | RuntimeException failure) { Posix.LIB.close(fd); throw failure; }
    }

    private static void pause(long deadline) throws IOException {
        if (System.nanoTime() >= deadline) throw new Busy();
        try { Thread.sleep(50); }
        catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Data root lock interrupted", interrupted);
        }
    }

    @Override public void close() throws IOException {
        if (fd >= 0) Posix.LIB.close(fd);
        else { try { lock.release(); } finally { channel.close(); } }
    }
}
