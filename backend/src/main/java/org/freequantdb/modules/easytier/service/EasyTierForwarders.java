package org.freequantdb.modules.easytier.service;

import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Own ephemeral localhost sockets for an allowlist of observed overlay BT peers. */
@Service
public class EasyTierForwarders {
    private static final String LOCAL = "127.0.0.1";
    private static final int LIMIT = 128;
    private static final byte[] NO_AUTH = {5, 1, 0};
    private final ExecutorService io = Executors.newCachedThreadPool(task -> {
        Thread worker = new Thread(task, "fqdb-easytier-forward");
        worker.setDaemon(true);
        return worker;
    });
    @PreDestroy void stop() {
        io.shutdownNow();
    }

    record Endpoint(String ip, int port) {
        byte[] address() {
            String[] bytes = ip.split("\\.", -1);
            if (bytes.length != 4) throw new IllegalArgumentException("Invalid EasyTier peer address");
            byte[] address = new byte[4];
            for (int i = 0; i < address.length; i++) {
                if (!bytes[i].matches("0|[1-9][0-9]{0,2}")) {
                    throw new IllegalArgumentException("Invalid EasyTier peer address");
                }
                int octet = Integer.parseInt(bytes[i]);
                if (octet > 255) throw new IllegalArgumentException("Invalid EasyTier peer address");
                address[i] = (byte) octet;
            }
            return address;
        }
    }

    private static int port(Object value) {
        if (value instanceof Integer number && number >= 1 && number <= 65535) return number;
        throw new IllegalArgumentException("Invalid EasyTier forwarding port");
    }

    static List<Endpoint> endpoints(Object raw) {
        if (!(raw instanceof List<?> entries) || entries.size() > 32) {
            throw new IllegalArgumentException("Invalid EasyTier route list");
        }
        var endpoints = new ArrayList<Endpoint>();
        for (Object value : entries) {
            if (!(value instanceof List<?> pair) || pair.size() != 2 || !(pair.get(0) instanceof String ip)) {
                throw new IllegalArgumentException("Invalid EasyTier peer endpoint");
            }
            var endpoint = new Endpoint(ip, port(pair.get(1)));
            endpoint.address();
            if (endpoints.contains(endpoint)) throw new IllegalArgumentException("Duplicate EasyTier peer endpoint");
            endpoints.add(endpoint);
        }
        return endpoints;
    }

    final class Group {
        final int proxy;
        final Map<Endpoint, ServerSocket> listeners = new LinkedHashMap<>();
        final Map<Socket, Pipe> clients = new LinkedHashMap<>();
        List<Endpoint> endpoints = List.of();
        boolean closed;

        Group(int proxy) {
            this.proxy = proxy;
        }

        synchronized Map<String, Object> routes(List<Endpoint> requested) throws IOException {
            if (closed) return snapshot();
            var removed = listeners.keySet().stream().filter(endpoint -> !requested.contains(endpoint)).toList();
            for (Endpoint endpoint : removed) {
                EasyTierForwarders.close(listeners.remove(endpoint));
                clients.values().stream().filter(pipe -> pipe.endpoint.equals(endpoint)).toList().forEach(Pipe::close);
            }
            try {
                for (Endpoint endpoint : requested) {
                    if (listeners.containsKey(endpoint)) continue;
                    var server = new ServerSocket();
                    try {
                        server.setReuseAddress(false);
                        server.bind(new InetSocketAddress(LOCAL, 0));
                        listeners.put(endpoint, server);
                        io.execute(() -> accept(server, endpoint));
                    } catch (IOException | RuntimeException error) {
                        EasyTierForwarders.close(server);
                        throw error;
                    }
                }
                endpoints = List.copyOf(requested);
                return snapshot();
            } catch (IOException | RuntimeException failure) {
                close();
                throw failure;
            }
        }

        synchronized Map<String, Object> snapshot() {
            var forwards = endpoints.stream().map(peer -> List.of(LOCAL, listeners.get(peer).getLocalPort())).toList();
            var active = clients.values().stream().filter(pipe -> pipe.ready).map(pipe -> pipe.endpoint).distinct()
                    .map(peer -> List.of(peer.ip(), peer.port())).toList();
            return Map.of("forwards", forwards, "active", active);
        }

        void accept(ServerSocket server, Endpoint endpoint) {
            try {
                while (!server.isClosed()) {
                    Socket socket = server.accept();
                    synchronized (this) {
                        if (closed || listeners.get(endpoint) != server || clients.size() >= LIMIT) {
                            EasyTierForwarders.close(socket);
                            continue;
                        }
                        var pipe = new Pipe(this, endpoint, socket);
                        clients.put(socket, pipe);
                        io.execute(pipe::transfer);
                    }
                }
            } catch (IOException ignored) {
                // Removal closes this exact listener, including an in-flight accept.
            }
        }

        synchronized void close() {
            closed = true;
            for (var listener : listeners.values()) EasyTierForwarders.close(listener);
            listeners.clear();
            endpoints = List.of();
            List.copyOf(clients.values()).forEach(Pipe::close);
        }
    }

    private final class Pipe {
        final Group group;
        final Endpoint endpoint;
        final Socket peer;
        final Socket socks = new Socket();
        boolean ready;

        Pipe(Group group, Endpoint endpoint, Socket peer) {
            this.group = group;
            this.endpoint = endpoint;
            this.peer = peer;
        }

        void transfer() {
            try {
                socks.connect(new InetSocketAddress(LOCAL, group.proxy), 12000);
                socks.setSoTimeout(12000);
                negotiate(socks);
                socks.setSoTimeout(0);
                synchronized (group) {
                    if (group.clients.get(peer) != this) return;
                    ready = true;
                }
                io.execute(() -> pipe(socks, peer));
                pipe(peer, socks);
            } catch (IOException ignored) {
                close();
            }
        }

        private void negotiate(Socket socks) throws IOException {
            var output = socks.getOutputStream();
            var input = new DataInputStream(socks.getInputStream());
            output.write(NO_AUTH);
            if (input.readUnsignedShort() != 0x0500) throw new IOException("Invalid EasyTier SOCKS handshake");
            int port = endpoint.port();
            byte[] request = {5, 1, 0, 1, 0, 0, 0, 0, (byte) (port >> 8), (byte) port};
            System.arraycopy(endpoint.address(), 0, request, 4, 4);
            output.write(request);
            if (input.readUnsignedShort() != 0x0500 || input.readUnsignedByte() != 0) {
                throw new IOException("EasyTier did not connect to the advertised BT port");
            }
            int addressLength = switch (input.readUnsignedByte()) {
                case 1 -> 4;
                case 3 -> input.readUnsignedByte();
                case 4 -> 16;
                default -> throw new IOException("Invalid EasyTier SOCKS address type");
            };
            input.skipNBytes(addressLength + 2L);
        }

        private void pipe(Socket source, Socket target) {
            try {
                source.getInputStream().transferTo(target.getOutputStream());
            } catch (IOException ignored) {
                // Either peer closed. The other direction must be closed as well.
            } finally {
                close();
            }
        }

        void close() {
            synchronized (group) {
                group.clients.remove(peer, this);
                EasyTierForwarders.close(peer);
                EasyTierForwarders.close(socks);
            }
        }
    }

    private static void close(java.io.Closeable resource) {
        try {
            resource.close();
        } catch (IOException ignored) {
            // The closed resource is no longer reachable by a forwarding group.
        }
    }
}
