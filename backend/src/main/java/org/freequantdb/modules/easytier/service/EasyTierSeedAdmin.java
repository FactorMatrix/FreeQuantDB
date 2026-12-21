package org.freequantdb.modules.easytier.service;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.network.NetworkProfiles;
import org.freequantdb.common.SdkOperation;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** Operate the private host seed control socket directly from Spring. */
@Service
public class EasyTierSeedAdmin {
    private static final int LIMIT = 4096;
    private final ObjectMapper mapper;
    private final NetworkProfiles profiles;
    private final AsyncOperations jobs;
    private final ExecutorService controller = Executors.newFixedThreadPool(2);

    public EasyTierSeedAdmin(ObjectMapper mapper, NetworkProfiles profiles, AsyncOperations jobs) {
        this.mapper = mapper;
        this.profiles = profiles;
        this.jobs = jobs;
    }

    @SdkOperation("easytier.seed_request")
    public Object seedRequest(Map<String, Object> args) {
        Path socket = EasyTierProcess.path(args.get("socket"));
        Object verb = args.get("action");
        if (!(args.get("options") instanceof Map<?, ?> options)) throw new IllegalArgumentException("无效的做种控制请求。");
        Map<String, Object> request;
        if ("status".equals(verb)) {
            if (!options.isEmpty()) throw new IllegalArgumentException("查看做种状态无需参数。");
            request = Map.of("action", verb);
        } else if ("set".equals(verb)) {
            if (!options.keySet().equals(Set.of("enabled")) || !(options.get("enabled") instanceof Boolean enabled)) {
                throw new IllegalArgumentException("请选择开启或关闭 EasyTier 做种。");
            }
            request = Map.of("action", verb, "enabled", enabled);
        } else {
            throw new IllegalArgumentException("无效的做种控制请求。");
        }
        return jobs.submit(controller, () -> {
            try {
                Object response = control(socket, request);
                return Map.of("status", profiles.networkSeedStatus(Map.of(
                        "response", response, "privateEndpoint", privateEndpoint(response))));
            } catch (IOException | RuntimeException unavailable) {
                // The controller's paths, peer configuration and diagnostics stay private.
                return Map.of("unavailable", true);
            }
        });
    }

    @SdkOperation("easytier.seed_config")
    public Object seedConfig(Map<String, Object> args) {
        if (!Boolean.TRUE.equals(args.get("unix")) || !(args.get("socket") instanceof String path)
                || path.isEmpty() || path.indexOf(0) >= 0 || path.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 107) return null;
        try {
            if (!Path.of(path).isAbsolute()) return null;
            var peers = new java.util.LinkedHashSet<>(Set.of("127.0.0.1", "::1"));
            if (args.get("peer") instanceof String peer && !peer.isEmpty()) {
                peers.add(org.freequantdb.infrastructure.network.IpAddress.controlPeer(peer));
            }
            return Map.of("path", path, "peers", peers);
        } catch (IllegalArgumentException invalid) { return null; }
    }

    public Object workbench(Path socket, Map<String, Object> request) {
        try {
            if (control(socket, request) instanceof Map<?, ?> reply && Boolean.TRUE.equals(reply.get("ok"))
                    && reply.get("status") != null) return reply.get("status");
        } catch (IOException e) {
            throw new IllegalStateException("无法管理公开组网，请稍后重试。", e);
        }
        throw new IllegalStateException("无法管理公开组网，请稍后重试。");
    }

    private Object control(Path socket, Map<String, Object> request) throws IOException {
        if (((int) Files.getAttribute(socket, "unix:mode", LinkOption.NOFOLLOW_LINKS) & 0170000) != 0140000) {
            throw new IOException("Invalid private seed control socket");
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        byte[] payload = mapper.writeValueAsBytes(request);
        var outgoing = ByteBuffer.allocate(payload.length + 1);
        outgoing.put(payload).put((byte) '\n').flip();
        try (var channel = SocketChannel.open(StandardProtocolFamily.UNIX); var selector = Selector.open()) {
            channel.configureBlocking(false);
            var key = channel.register(selector, 0);
            if (!channel.connect(UnixDomainSocketAddress.of(socket))) {
                while (!channel.finishConnect()) waitFor(selector, key, SelectionKey.OP_CONNECT, deadline);
            }
            while (outgoing.hasRemaining()) {
                if (channel.write(outgoing) == 0) waitFor(selector, key, SelectionKey.OP_WRITE, deadline);
            }
            var incoming = ByteBuffer.allocate(LIMIT + 1);
            while (incoming.hasRemaining()) {
                int old = incoming.position();
                int read = channel.read(incoming);
                if (read < 0 || System.nanoTime() >= deadline) break;
                if (read == 0) waitFor(selector, key, SelectionKey.OP_READ, deadline);
                for (int position = old; position < incoming.position(); position++) {
                    if (incoming.get(position) != '\n') continue;
                    if (position != incoming.position() - 1 || incoming.position() > LIMIT) {
                        throw new IOException("Invalid seed control response framing");
                    }
                    return mapper.readerFor(Object.class).with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                            .readValue(Arrays.copyOf(incoming.array(), position));
                }
            }
        }
        throw new IOException("Incomplete seed control response");
    }

    private static void waitFor(Selector selector, SelectionKey key, int event, long deadline) throws IOException {
        long timeout = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
        if (timeout <= 0 || Thread.currentThread().isInterrupted()) throw new IOException("Seed control request timed out");
        key.interestOps(event);
        selector.select(timeout);
        selector.selectedKeys().clear();
    }

    private static boolean privateEndpoint(Object response) {
        if (!(response instanceof Map<?, ?> reply) || !(reply.get("status") instanceof Map<?, ?> status)) return false;
        try {
            long ip = EasyTierIsolation.number(status.get("ip"));
            long first = ip >> 24, second = (ip >> 16) & 255, network = ip >> 8;
            return (ip != 0 && first == 0) || first == 10 || first >= 240 || (first == 169 && second == 254)
                    || (first == 172 && second >= 16 && second <= 31) || (first == 192 && second == 168)
                    || network == 0xc00002 || network == 0xc63364 || network == 0xcb0071
                    || (network == 0xc00000 && ip != 0xc0000009L && ip != 0xc000000aL)
                    || (first == 198 && (second == 18 || second == 19));
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    @PreDestroy void close() { controller.shutdownNow(); }
}
