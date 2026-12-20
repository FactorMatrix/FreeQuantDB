package org.freequantdb.infrastructure.torrent;

import org.freequantdb.infrastructure.sqlite.WorkerRoot;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import java.util.logging.Level;
import java.util.logging.Logger;

/** One ordered disk writer per native session. libtorrent's alert thread never waits for a sync. */
final class ResumeDataWriter implements AutoCloseable {
    interface Stage { Path write(Path directory, byte[] bytes) throws IOException; }
    static final int WINDOW = 24;
    private static final Logger LOG = Logger.getLogger(ResumeDataWriter.class.getName());
    private final Object publishing = new Object();
    private final WorkerRoot guard;
    private final Stage stage;
    private final boolean managed;
    private final LinkedHashMap<String,byte[]> queue = new LinkedHashMap<>();
    private final Map<String,byte[]> digests = new LinkedHashMap<>(128,.75f,true) {
        @Override protected boolean removeEldestEntry(Map.Entry<String,byte[]> row) { return size() > 4096; }
    };
    private Thread worker;
    private String writing;
    private byte[] writingBytes;
    private boolean superseded, closed;
    private long pendingBytes;

    ResumeDataWriter(WorkerRoot guard, boolean managed) { this(guard,managed,ResumeDataWriter::stage); }
    ResumeDataWriter(WorkerRoot guard, boolean managed, Stage stage) { this.guard=guard; this.managed=managed; this.stage=stage; }

    synchronized int capacity() {
        if (pendingBytes >= 4 * 1024 * 1024) return 0;
        return Math.max(0, WINDOW - queue.size() - (writing == null ? 0 : 1));
    }

    synchronized void offer(String id, byte[] bytes) {
        if (closed) throw new IllegalStateException("Resume writer has closed");
        var previous = queue.put(id,bytes);
        pendingBytes += bytes.length - (previous == null ? 0 : previous.length);
        if (id.equals(writing)) superseded = true;
        if (worker == null) {
            worker = new Thread(this::run,"fqdb-bt-resume");
            worker.setDaemon(true);
            worker.start();
        }
        notifyAll();
    }

    synchronized byte[] latest(String id) {
        byte[] queued = queue.get(id);
        return queued != null ? queued : id.equals(writing) && !superseded ? writingBytes : null;
    }

    void discard(String id) { stopWriting(id, true); }

    // The local removal journal owns the final file and must be able to restore it on rollback.
    void freeze(String id) { stopWriting(id, false); }

    private void stopWriting(String id, boolean unlink) {
        synchronized (publishing) {
            synchronized (this) {
                if (id.equals(writing)) superseded = true;
                var removed = queue.remove(id);
                if (removed != null) pendingBytes -= removed.length;
                digests.remove(id);
            }
            if (unlink && guard.available()) {
                try {
                    Path root = guard.checked();
                    var directory = TorrentSessionFiles.inside(root, root, root.resolve(".state/state"));
                    Files.deleteIfExists(directory.resolve(id + ".fastresume"));
                } catch (IOException | RuntimeException error) {
                    LOG.log(Level.WARNING, "Could not discard BT resume data for " + id, error);
                }
            }
        }
    }

    private static Path stage(Path directory,byte[] bytes) throws IOException {
        Path file = Files.createTempFile(directory,".fqdb-resume-","");
        try {
            try (var output = FileChannel.open(file,StandardOpenOption.WRITE)) {
                var buffer = java.nio.ByteBuffer.wrap(bytes);
                while (buffer.hasRemaining()) output.write(buffer);
                output.force(false);
            }
            return file;
        } catch (IOException error) { Files.deleteIfExists(file); throw error; }
    }

    private void run() {
        while (true) {
            String id;
            byte[] data;
            synchronized (this) {
                while (queue.isEmpty() && !closed) {
                    try { wait(); } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); return; }
                }
                if (queue.isEmpty()) return;
                var first = queue.entrySet().iterator().next();
                id = first.getKey(); data = first.getValue(); queue.remove(id);
                pendingBytes -= data.length;
                writing=id; writingBytes=data; superseded=false;
            }
            try { persist(id,data); }
            catch (IOException | RuntimeException error) { LOG.log(Level.WARNING,"Could not persist BT resume data for " + id,error); }
            finally { synchronized(this) { writing=null; writingBytes=null; notifyAll(); } }
        }
    }

    private void persist(String id, byte[] bytes) throws IOException {
        byte[] fingerprint;
        try { fingerprint = MessageDigest.getInstance("SHA-256").digest(bytes); }
        catch (java.security.NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
        Path root = guard.checked();
        var directory = TorrentSessionFiles.inside(root,root,root.resolve(".state/state"));
        Path target = directory.resolve(id + ".fastresume");
        boolean identical;
        synchronized(this) { identical = Arrays.equals(fingerprint,digests.get(id)); }
        if (identical && Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS)) return;
        if (!managed) Files.createDirectories(directory);
        for (int attempt = 1; ; attempt++) {
            try {
                var prepared = stage.write(directory,bytes);
                try {
                    synchronized (publishing) {
                        synchronized (this) { if (superseded) return; }
                        guard.checked();
                        Files.move(prepared,target,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
                        synchronized (this) { digests.put(id,fingerprint); }
                    }
                } finally { Files.deleteIfExists(prepared); }
                return;
            } catch (IOException failure) {
                if (attempt >= 3 || !guard.available()) throw failure;
                synchronized(this) { if (superseded) return; }
                try { Thread.sleep(50L * attempt); }
                catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new IOException(interrupted); }
            }
        }
    }

    @Override public void close() {
        Thread thread;
        synchronized(this) { closed=true; thread=worker; notifyAll(); }
        if (thread == null) return;
        boolean interrupted=false;
        while (thread.isAlive()) {
            try { thread.join(); } catch (InterruptedException signal) { interrupted=true; }
        }
        if (interrupted) Thread.currentThread().interrupt();
    }
}
