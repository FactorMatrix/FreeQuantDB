package org.freequantdb.infrastructure.filesystem;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.common.SdkOperation;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.Channels;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributeView;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Atomic snapshot installation, including a verified cross-filesystem copy. */
@Service
public class FileOperations {
    private final AsyncOperations jobs;
    public FileOperations(AsyncOperations jobs) { this.jobs = jobs; }

    @SdkOperation("files.install_immutable")
    public CompletableFuture<Map<String,Object>> filesInstallImmutable(Map<String, Object> args) {
        return transfer(args, FileOperations::installImmutable);
    }

    @SdkOperation("files.atomic_link")
    public CompletableFuture<Map<String,Object>> filesAtomicLink(Map<String, Object> args) {
        return transfer(args, FileOperations::atomicLink);
    }

    @FunctionalInterface
    private interface Transfer { void copy(Path from, Path to, boolean verify) throws IOException; }

    private CompletableFuture<Map<String,Object>> transfer(Map<String,Object> args, Transfer transfer) {
        if (!(args.get("source") instanceof String source) || source.isEmpty()
                || !(args.get("destination") instanceof String destination) || destination.isEmpty()
                || !(args.get("verify_copy") instanceof Boolean verify))
            throw new IllegalArgumentException("Invalid snapshot operation");
        Path from = Path.of(source).toAbsolutePath(), to = Path.of(destination).toAbsolutePath();
        return jobs.submit(() -> {
            try {
                transfer.copy(from, to, verify);
                return Map.of("status", "ok");
            } catch (IOException error) {
                String kind = error instanceof FileAlreadyExistsException ? "exists"
                        : error instanceof NoSuchFileException ? "missing"
                        : error instanceof AccessDeniedException ? "denied"
                        : error instanceof InvalidCopy ? "invalid_copy" : "io";
                return Map.of("status", kind, "message", String.valueOf(error.getMessage()));
            }
        });
    }

    public static void atomicLink(Path source, Path destination, boolean verify) throws IOException {
        Files.createDirectories(destination.getParent());
        Path temporary = Files.createTempFile(destination.getParent(), ".fqdb-switch-", "");
        Files.delete(temporary);
        boolean created = false;
        try {
            installImmutable(source, temporary, verify);
            created = true;
            Files.move(temporary, destination, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            created = false;
        } finally {
            if (created) Files.deleteIfExists(temporary);
        }
    }

    public static void installImmutable(Path source, Path destination, boolean verify) throws IOException {
        Files.createDirectories(destination.getParent());
        Path realSource = source.toRealPath();
        try {
            Files.createLink(destination, realSource);
            return;
        } catch (FileAlreadyExistsException | AccessDeniedException | NoSuchFileException error) {
            throw error;
        } catch (IOException error) {
            if (Files.getFileStore(realSource).equals(Files.getFileStore(destination.getParent()))) throw error;
        }
        Path temporary = Files.createTempFile(destination.getParent(), ".fqdb-copy-", "");
        try {
            var before = Files.readAttributes(realSource, BasicFileAttributes.class);
            try (var incoming = FileChannel.open(realSource, StandardOpenOption.READ);
                 var outgoing = FileChannel.open(temporary, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                var buffer = ByteBuffer.allocateDirect(1024 * 1024);
                while (incoming.read(buffer) != -1) {
                    buffer.flip();
                    while (buffer.hasRemaining()) outgoing.write(buffer);
                    buffer.clear();
                }
                outgoing.force(true);
                var after = Files.readAttributes(realSource, BasicFileAttributes.class);
                if (before.size() != after.size() || before.size() != incoming.size()
                        || before.size() != outgoing.size() || !before.lastModifiedTime().equals(after.lastModifiedTime())
                        || !Objects.equals(before.fileKey(), after.fileKey()))
                    throw new InvalidCopy("Cross-filesystem staging source changed while copying");
            }
            Files.getFileAttributeView(temporary, BasicFileAttributeView.class)
                    .setTimes(before.lastModifiedTime(), before.lastAccessTime(), null);
            if (verify && !Arrays.equals(digest(realSource), digest(temporary)))
                throw new InvalidCopy("Cross-filesystem staging copy checksum mismatch");
            Files.createLink(destination, temporary);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    private static final class InvalidCopy extends IOException {
        InvalidCopy(String message) { super(message); }
    }

    public static void writeAtomic(Path path, byte[] value, boolean immutable) throws IOException {
        writeAtomic(path, immutable, output -> output.write(value));
    }

    @FunctionalInterface
    public interface FileWriter { void write(OutputStream output) throws IOException; }

    public static void writeAtomic(Path path, boolean immutable, FileWriter writer) throws IOException {
        Files.createDirectories(path.getParent());
        Path temporary = Files.createTempFile(path.getParent(), ".fqdb-write-", "");
        try {
            try (var output = FileChannel.open(temporary, StandardOpenOption.WRITE)) {
                writer.write(Channels.newOutputStream(output));
                output.force(true);
            }
            if (immutable) Files.createLink(path, temporary);
            else Files.move(temporary, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    public record DigestedFile(byte[] digest, long bytesRead, java.util.List<Number> stamp) {}

    public static byte[] digest(Path path) throws IOException {
        return digestWithStamp(path).digest();
    }

    /** Compute SHA-256 and detect concurrent file modification during the read. */
    public static DigestedFile digestWithStamp(Path path) throws IOException {
        final MessageDigest digest;
        try { digest = MessageDigest.getInstance("SHA-256"); }
        catch (NoSuchAlgorithmException error) { throw new IllegalStateException(error); }
        var before = LocalFileEvidence.stamp(path);
        long size = before != null ? before.get(2).longValue() : Files.size(path);
        long total = 0;
        try (var input = Files.newInputStream(path)) {
            byte[] buffer = new byte[(int) Math.max(1, Math.min(262_144, size))];
            for (int n; (n = input.read(buffer)) != -1;) {
                if (n > 0) {
                    digest.update(buffer, 0, n);
                    total += n;
                }
            }
        }
        var after = LocalFileEvidence.stamp(path);
        if (before != null && !before.equals(after)) {
            throw new IOException("File changed while computing digest: " + path.getFileName());
        }
        return new DigestedFile(digest.digest(), total, before == null ? java.util.List.of() : before);
    }
}
