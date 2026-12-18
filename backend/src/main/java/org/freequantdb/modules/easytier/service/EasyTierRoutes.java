package org.freequantdb.modules.easytier.service;

import org.freequantdb.interfaces.sdk.ManagementDomain;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

import org.springframework.stereotype.Service;

/** Interpret the observed overlay routes without owning a socket or reading credentials. */
@Service
public class EasyTierRoutes implements ManagementDomain {
    private static final int MAX_PEERS = 32;
    private static final Pattern ANNOUNCEMENT = Pattern.compile("fqdb-bt-v1-([1-9][0-9]{0,4})");
    private static final long IPV4 = 0xFFFFFFFFL;
    private static final Comparator<Peer> PREFERENCE = Comparator.comparingLong(Peer::hops)
            .thenComparing(Peer::ip).thenComparingInt(Peer::port);

    @Override
    public Set<String> operations() {
        return Set.of("overlay.identity", "overlay.endpoints", "overlay.seeds", "overlay.state",
                "overlay.host_state", "overlay.loopback_target", "overlay.peer_file");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "overlay.identity" -> identity(args);
            case "overlay.endpoints" -> endpoints(args).stream().map(p -> List.of(p.ip(), p.port())).toList();
            case "overlay.seeds" -> seeds(args);
            case "overlay.state" -> state(args);
            case "overlay.host_state" -> hostState(args);
            case "overlay.loopback_target" -> loopbackTarget(args);
            case "overlay.peer_file" -> peerFile(args);
            default -> throw new IllegalArgumentException("Unknown EasyTier routing operation");
        };
    }

    private record Address(long ip, int prefix) {
        long mask() { return (IPV4 << (32 - prefix)) & IPV4; }
        long network() { return ip & mask(); }
        long broadcast() { return network() | (IPV4 ^ mask()); }
        boolean usableIn(Address subnet) {
            return prefix == subnet.prefix() && network() == subnet.network()
                    && ip != subnet.network() && ip != subnet.broadcast();
        }
        String host() {
            return "%d.%d.%d.%d".formatted(ip >>> 24, (ip >>> 16) & 255, (ip >>> 8) & 255, ip & 255);
        }
    }

    private record Peer(String ip, int port, long hops, Number latency) {}

    private static long ipv4(String raw) {
        String[] parts = raw.split("\\.", -1);
        if (parts.length != 4) throw new IllegalArgumentException("Invalid IPv4 address");
        long ip = 0;
        for (String part : parts) {
            if (!part.matches("0|[1-9][0-9]{0,2}")) throw new IllegalArgumentException("Invalid IPv4 address");
            int byteValue = Integer.parseInt(part);
            if (byteValue > 255) throw new IllegalArgumentException("Invalid IPv4 address");
            ip = (ip << 8) | byteValue;
        }
        return ip;
    }

    private static Address address(Object raw) {
        if (!(raw instanceof String text)) return null;
        String[] address = text.split("/", -1);
        if (address.length > 2) return null;
        try {
            int prefix = 32;
            if (address.length == 2) {
                String value = address[1];
                if (value.contains(".")) {
                    long mask = ipv4(value);
                    int bits = Long.bitCount(mask);
                    long prefixMask = (IPV4 << (32 - bits)) & IPV4;
                    if (mask == prefixMask) {
                        prefix = bits;
                    } else if ((IPV4 ^ mask) == ((IPV4 << bits) & IPV4)) {
                        prefix = 32 - bits;
                    } else {
                        return null;
                    }
                } else {
                    if (!value.matches("[0-9]+")) return null;
                    prefix = Integer.parseInt(value);
                }
            }
            return prefix >= 0 && prefix <= 32 ? new Address(ipv4(address[0]), prefix) : null;
        } catch (IllegalArgumentException error) {
            return null;
        }
    }

    private static long hops(Object value) {
        if (value instanceof Integer || value instanceof Long) return ((Number) value).longValue();
        if (value instanceof BigInteger integer) return integer.signum() > 0 ? Long.MAX_VALUE : -1;
        return -1;
    }

    private static List<?> observed(Map<String, Object> args) {
        return args.get("routes") instanceof List<?> routes ? routes : List.of();
    }

    private static Map<String, Object> identity(Map<String, Object> args) {
        Object hostname = args.get("hostname");
        Address subnet = address(args.get("subnet"));
        Address local = null;
        int localRows = 0;
        boolean peer = false;
        for (Object row : observed(args)) {
            if (!(row instanceof Map<?, ?> route)) continue;
            Object path = route.get("path_len");
            if (Objects.equals(hostname, route.get("hostname"))) {
                if (Boolean.FALSE.equals(path) || (path instanceof Number count && count.doubleValue() == 0)) {
                    localRows++;
                    local = address(route.get("ipv4"));
                }
            } else if (hops(path) > 0) {
                peer = true;
            }
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("local", localRows == 1 && local != null && subnet != null && local.usableIn(subnet) ? local.host() : null);
        result.put("has_peer", peer);
        return result;
    }

    private static List<Peer> endpoints(Map<String, Object> args) {
        Object hostname = args.get("hostname");
        Address local = address(args.get("local"));
        Address subnet = address(args.get("subnet"));
        Map<String, Peer> peers = new HashMap<>();
        for (Object row : observed(args)) {
            if (!(row instanceof Map<?, ?> route)) continue;
            long hops = hops(route.get("path_len"));
            if (hops < 1 || (hostname != null && Objects.equals(hostname, route.get("hostname")))) continue;
            Address address = address(route.get("ipv4"));
            if (address == null) continue;
            if (local != null && address.ip() == local.ip()) {
                throw new IllegalArgumentException("Public EasyTier address collision; stop and restart to obtain another address");
            }
            if (subnet == null || !address.usableIn(subnet) || !(route.get("hostname") instanceof String remote)) continue;
            var match = ANNOUNCEMENT.matcher(remote);
            if (!match.matches()) continue;
            int port = Integer.parseInt(match.group(1));
            if (port > 65535) continue;
            Peer peer = new Peer(address.host(), port, hops, null);
            peers.merge(peer.ip(), peer, (first, second) -> PREFERENCE.compare(first, second) <= 0 ? first : second);
        }
        return peers.values().stream().sorted(PREFERENCE).limit(MAX_PEERS).toList();
    }

    private static List<Map<String, Object>> seeds(Map<String, Object> args) {
        List<Peer> discovered = endpoints(args);
        Object hostname = args.get("hostname");
        Address local = address(args.get("local"));
        Address subnet = address(args.get("subnet"));
        List<?> fixed = args.get("peer_endpoint") instanceof List<?> endpoint ? endpoint : List.of();
        List<Peer> requested = fixed.isEmpty() ? discovered
                : List.of(new Peer((String) fixed.get(0), ((Number) fixed.get(1)).intValue(), 0, null));
        Map<String, Integer> ports = new HashMap<>();
        requested.forEach(peer -> ports.put(peer.ip(), peer.port()));
        Map<String, Peer> nodes = new HashMap<>();
        for (Object row : observed(args)) {
            if (!(row instanceof Map<?, ?> route) || Objects.equals(hostname, route.get("hostname"))) continue;
            long hops = hops(route.get("path_len"));
            if (hops < 1 || hops > Integer.MAX_VALUE) continue;
            Address address = address(route.get("ipv4"));
            if (address == null || subnet == null || !address.usableIn(subnet) || (local != null && address.ip() == local.ip())) {
                continue;
            }
            int port = ports.getOrDefault(address.host(), -1);
            if (port < 0 || (fixed.isEmpty() && !("fqdb-bt-v1-" + port).equals(route.get("hostname")))) continue;
            Number latency = route.get("next_hop_lat") instanceof Number value && hops == 1
                    && value.doubleValue() > 0 && value.doubleValue() <= 60_000 ? value : null;
            Peer node = new Peer(address.host(), port, hops, latency);
            nodes.merge(node.ip(), node, (first, second) -> first.hops() <= second.hops() ? first : second);
        }
        List<Map<String, Object>> result = new ArrayList<>();
        for (Peer peer : requested) {
            Peer node = nodes.get(peer.ip());
            if (node != null) {
                Map<String, Object> display = new LinkedHashMap<>();
                display.put("ip", node.ip());
                display.put("port", node.port());
                display.put("hops", node.hops());
                display.put("latency_ms", node.latency());
                result.add(display);
            }
        }
        return result;
    }

    private static Map<String, Object> state(Map<String, Object> args) {
        boolean ready = args.get("local") != null && Boolean.TRUE.equals(args.get("listening"));
        boolean joined = Boolean.TRUE.equals(args.get("joined"));
        boolean connected = ready && Boolean.TRUE.equals(args.get("has_peer"));
        if (!ready && !joined && Boolean.TRUE.equals(args.get("expired"))) {
            throw new IllegalArgumentException("连接 EasyTier 网络超时，请稍后重试。");
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("connected", connected);
        result.put("waiting", ready && !connected);
        result.put("starting", !ready);
        result.put("virtual_ip", ready ? args.get("local") : null);
        result.put("interval", ready || joined ? args.get("route_interval") : 1);
        return result;
    }

    private static Map<String, Object> hostState(Map<String, Object> args) {
        Map<String, Object> facts = identity(args);
        boolean ready = facts.get("local") != null && Objects.equals(facts.get("local"), args.get("expected"));
        if (!ready) {
            if (Boolean.TRUE.equals(args.get("expired"))) {
                return Map.of("state", "starting", "interval", 1, "error", "无法确认 EasyTier 本机路由，请检查配置后重试。");
            }
            return Map.of("state", "starting", "interval", 1);
        }
        long peers = observed(args).stream()
                .filter(row -> row instanceof Map<?, ?> route && hops(route.get("path_len")) > 0).count();
        return Map.of("state", "online", "interval", 5, "peers", peers);
    }

    private static boolean validPort(Object value) {
        long port = hops(value);
        return port > 0 && port <= 65535;
    }

    private static boolean loopbackTarget(Map<String, Object> args) {
        if (!"127.0.0.1".equals(args.get("host")) || !validPort(args.get("port"))) {
            throw new IllegalArgumentException("做种只允许连接当前 fqdb 的本机回环 TCP 端口。");
        }
        return true;
    }

    private static Map<String, Object> peerFile(Map<String, Object> args) {
        if (!(args.get("data") instanceof Map<?, ?> peer) || !peer.keySet().equals(Set.of("ip", "port"))) {
            throw new IllegalArgumentException("A peer file must contain only ip and port");
        }
        Address subnet = address(args.get("subnet"));
        Address local = address(args.get("local"));
        Object raw = peer.get("ip");
        Address parsed = raw instanceof String text && !text.contains("/") ? address(text) : null;
        if (raw instanceof Integer || raw instanceof Long) {
            long number = ((Number) raw).longValue();
            if (number >= 0 && number <= IPV4) parsed = new Address(number, 32);
        }
        if (subnet == null || parsed == null || parsed.prefix() != 32 || parsed.ip() == subnet.network()
                || parsed.ip() == subnet.broadcast() || (parsed.ip() & subnet.mask()) != subnet.network()
                || (local != null && parsed.ip() == local.ip()) || !validPort(peer.get("port"))) {
            throw new IllegalArgumentException("Peer must have another unicast overlay address and an actual TCP port");
        }
        return Map.of("ip", parsed.host(), "port", peer.get("port"));
    }
}
