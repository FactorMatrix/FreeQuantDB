package org.freequantdb.infrastructure.sqlite;

import org.freequantdb.common.StorageException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/** A pool lives only as long as the lock of its resident data root. SDK-only databases stay transient. */
public final class ResidentConnections implements AutoCloseable {
    private static final ConcurrentHashMap<Path,ResidentConnections> ACTIVE = new ConcurrentHashMap<>();
    private final Path path;
    private final Object identity;
    private final Lane readers = new Lane(3);
    private final Lane writer = new Lane(1);

    private ResidentConnections(Path path) throws IOException {
        this.path = path;
        this.identity = identity(path);
    }

    private static Object identity(Path path) throws IOException {
        var attributes = Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!attributes.isRegularFile()) throw new IOException("Invalid database file");
        return attributes.fileKey();
    }

    public static ResidentConnections open(String filename) throws IOException {
        var path = Path.of(filename).toAbsolutePath().normalize();
        var pool = new ResidentConnections(path);
        if (ACTIVE.putIfAbsent(path, pool) != null) throw new IllegalStateException("Database already in use");
        return pool;
    }

    static boolean isActive(Path path) {
        return ACTIVE.containsKey(path.toAbsolutePath().normalize());
    }

    static Lease borrow(Path path, boolean readOnly) throws SQLException {
        var pool = ACTIVE.get(path);
        if (pool == null || pool.identity == null) return new Lease(null, SqliteAccess.connect(path, readOnly));
        Lane lane = readOnly ? pool.readers : pool.writer;
        try {
            if (!lane.slots.tryAcquire(30, TimeUnit.SECONDS)) throw new SQLException("Database busy");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SQLException("Database wait interrupted",e);
        }
        try {
            if (ACTIVE.get(path) != pool || !pool.identity.equals(identity(path)))
                throw new SQLException("Database identity changed");
            Connection connection;
            synchronized (lane) { connection = lane.idle.pollFirst(); }
            return new Lease(lane, connection == null ? SqliteAccess.connect(path, readOnly) : connection);
        } catch (IOException e) {
            lane.slots.release();
            throw new StorageException(e);
        } catch (RuntimeException | SQLException e) {
            lane.slots.release();
            throw e;
        }
    }

    private static final class Lane {
        final Semaphore slots;
        final ArrayDeque<Connection> idle = new ArrayDeque<>();
        boolean closed;

        Lane(int capacity) { slots = new Semaphore(capacity, true); }

        synchronized void close() {
            closed = true;
            while (!idle.isEmpty()) {
                try { idle.pop().close(); }
                catch (SQLException error) { error.printStackTrace(System.err); }
            }
        }
    }

    static final class Lease implements AutoCloseable {
        private final Lane lane;
        final Connection connection;
        private boolean committed;

        Lease(Lane lane, Connection connection) {
            this.lane = lane;
            this.connection = connection;
        }

        void commit() throws SQLException {
            // Returning to auto-commit ends SQLite's transaction without starting another IMMEDIATE one.
            connection.setAutoCommit(true);
            committed = true;
        }

        @Override public void close() throws SQLException {
            try {
                if (lane != null && committed) {
                    synchronized (lane) {
                        if (!lane.closed) {
                            lane.idle.addLast(connection);
                            return;
                        }
                    }
                }
                // A failed transaction is rolled back by closing the physical connection.
                connection.close();
            } finally {
                if (lane != null) lane.slots.release();
            }
        }
    }

    @Override public void close() {
        ACTIVE.remove(path, this);
        readers.close();
        writer.close();
    }
}
