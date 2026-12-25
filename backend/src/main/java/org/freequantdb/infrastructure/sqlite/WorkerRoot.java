package org.freequantdb.infrastructure.sqlite;

import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/** Pins the identities established by the configured root before a worker performs deferred disk writes. */
public final class WorkerRoot {
    private final Path root;
    private final List<List<Number>> identity;
    private final boolean managed;
    private volatile long verifiedAt;

    public WorkerRoot(Path root) { this(root,true); }

    /** Unmanaged native sessions still pin the identity of the directory passed to libtorrent. */
    public static WorkerRoot forNativeSession(Path root) {
        return new WorkerRoot(root,java.nio.file.Files.exists(root.resolve(".state/root-id.json")));
    }

    private WorkerRoot(Path root, boolean managed) {
        this.managed = managed;
        this.root = root.toAbsolutePath().normalize();
        this.identity = inspect();
        this.verifiedAt = System.nanoTime();
    }

    public void requireDatabase(Path path) {
        if (!root.resolve(".state/state/index.sqlite3").equals(path.toAbsolutePath().normalize()))
            throw unavailable("the job database is outside this data directory");
    }

    public boolean managed() { return managed; }

    public boolean available() {
        try { checked(); return true; }
        catch (IllegalArgumentException missing) { return false; }
    }

    public Path checked() {
        if (!identity.equals(inspect())) throw unavailable("the data directory or its mount has changed");
        verifiedAt = System.nanoTime();
        return root;
    }

    /** Reuse a recent mount check on high-frequency read paths so network mounts do not stall every poll. */
    public Path checkedRecently(long maxAgeNanos) {
        if (maxAgeNanos > 0 && System.nanoTime() - verifiedAt < maxAgeNanos) return root;
        return checked();
    }

    private List<List<Number>> inspect() {
        try {
            if (!managed) return List.of(LocalFileEvidence.directoryIdentity(root));
            var identity = new ArrayList<List<Number>>();
            for (Path dir : List.of(root, root.resolve(".state"), root.resolve("data"), root.resolve("catalog")))
                identity.add(LocalFileEvidence.directoryIdentity(dir));
            Path marker = root.resolve(".state/root-id.json");
            var stamp = LocalFileEvidence.stamp(marker);
            if (stamp == null) throw new IOException("the recorded data root marker is missing");
            identity.add(List.of(stamp.get(0), stamp.get(1), stamp.get(3)));
            return identity;
        } catch (IOException | IllegalArgumentException error) {
            throw unavailable(error.getMessage());
        }
    }

    private IllegalArgumentException unavailable(String detail) {
        return new IllegalArgumentException("Data directory unavailable: " + root + ". " + detail
                + ". Restore its storage or select another data directory.");
    }
}
