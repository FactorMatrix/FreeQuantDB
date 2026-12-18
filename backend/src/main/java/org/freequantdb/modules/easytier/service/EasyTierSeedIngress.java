package org.freequantdb.modules.easytier.service;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.function.Supplier;

/** Forward the host's one advertised BT port only to its currently authorized native loopback listener. */
final class EasyTierSeedIngress implements AutoCloseable {
    private final Supplier<Integer> target;
    private final ExecutorService io;
    private final ServerSocket listener;
    private final HashMap<Socket, Socket> clients = new HashMap<>();
    private boolean accepting;

    EasyTierSeedIngress(Supplier<Integer> target, ExecutorService io) throws IOException {
        this.target = target;
        this.io = io;
        listener = EasyTierLocalCore.listener();
        io.execute(this::accept);
    }

    int port() { return listener.getLocalPort(); }

    synchronized void enable() { if (!listener.isClosed()) accepting = true; }

    synchronized void pause() {
        accepting = false;
        for (var source : List.copyOf(clients.keySet())) release(source);
    }

    private void connect(Socket destination) throws IOException {
        Integer observed = target.get();
        if (observed == null || observed == port()) throw new IOException("No active local BT listener");
        destination.connect(new InetSocketAddress("127.0.0.1", observed), 3000);
        if (!Objects.equals(observed, target.get())) throw new IOException("Local BT listener changed");
    }

    boolean ready() {
        try (Socket socket = new Socket()) {
            connect(socket);
            return true;
        } catch (IOException error) {
            return false;
        }
    }

    private void accept() {
        try {
            while (!listener.isClosed()) {
                Socket source = listener.accept();
                synchronized (this) {
                    if (!accepting || listener.isClosed() || clients.size() >= 128) {
                        close(source);
                        continue;
                    }
                    Socket destination = new Socket();
                    clients.put(source, destination);
                    io.execute(() -> forward(source, destination));
                }
            }
        } catch (IOException ignored) {
            // Closing this instance releases any pending accept.
        }
    }

    private void forward(Socket source, Socket destination) {
        try {
            connect(destination);
            synchronized (this) {
                if (clients.get(source) != destination) return;
                io.execute(() -> copy(destination, source, source));
            }
            copy(source, destination, source);
        } catch (IOException | RuntimeException error) {
            release(source);
        }
    }

    private void copy(Socket from, Socket to, Socket source) {
        try {
            from.getInputStream().transferTo(to.getOutputStream());
        } catch (IOException ignored) {
            // Either side may close first.
        } finally {
            release(source);
        }
    }

    private synchronized void release(Socket source) {
        Socket destination = clients.remove(source);
        if (destination != null) close(destination);
        close(source);
    }

    private static void close(AutoCloseable value) {
        try { value.close(); } catch (Exception ignored) { }
    }

    @Override public synchronized void close() {
        close(listener);
        pause();
    }
}
