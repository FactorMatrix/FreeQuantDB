package org.freequantdb.modules.easytier.service;

import org.freequantdb.common.SdkOperation;

import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** Decide which sockets and destinations may cross the isolated Linux overlay. */
@Service
public class EasyTierIsolation {
    private static final long IPV4_LIMIT = 1L << 32;
    private static final String TABLE = "fqdb_easytier";
    private static final String TUN = "fqdbtun0";
    private static final String NON_PUBLIC = """
            0.0.0.0/8 10.0.0.0/8 100.64.0.0/10 127.0.0.0/8 169.254.0.0/16 172.16.0.0/12
            192.0.0.0/24 192.0.2.0/24 192.88.99.0/24 192.168.0.0/16 198.18.0.0/15
            198.51.100.0/24 203.0.113.0/24 224.0.0.0/4 240.0.0.0/4
            """;
    private static final String FIREWALL = """
            table inet fqdb_easytier {
                set bt { type inet_service; }
                set peer { type ipv4_addr . inet_service; }
                chain input { type filter hook input priority filter; policy drop;
                    iifname "lo" accept
                    iifname "fqdbwan0" ct direction reply ct state established,related accept
                    iifname "fqdbtun0" ip daddr %1$s tcp dport @bt ct direction original counter accept
                    iifname "fqdbtun0" ip daddr %1$s ip saddr . tcp sport @peer ct direction reply ct state established accept
                    iifname "fqdbtun0" counter drop
                }
                chain forward { type filter hook forward priority filter; policy drop;
                    iifname "fqdbtun0" counter drop
                }
                chain output { type filter hook output priority filter; policy drop;
                    oifname "lo" accept
                    oifname "fqdbtun0" ip saddr %1$s tcp sport @bt ct direction reply ct state established accept
                    oifname "fqdbtun0" ip saddr %1$s ip daddr . tcp dport @peer ct direction original accept
                    oifname "fqdbwan0" meta skuid 0 ip daddr 10.0.2.3 meta l4proto { tcp, udp } th dport 53 accept
                    oifname "fqdbwan0" ip daddr { %2$s } drop
                    oifname "fqdbwan0" meta skuid 0 meta nfproto ipv4 meta l4proto { tcp, udp } accept
                }
            }
            """;

    @SdkOperation("easytier.isolation_address")
    public Object isolationAddress(Map<String, Object> args) {
        return address(args.get("address"));
    }

    @SdkOperation("easytier.isolation_exclusions")
    public Object isolationExclusions(Map<String, Object> args) {
        return exclusions(args.get("routes"));
    }

    @SdkOperation("easytier.isolation_rules")
    public Object isolationRules(Map<String, Object> args) {
        return policy(args);
    }

    @SdkOperation("easytier.isolation_peers")
    public Object isolationPeers(Map<String, Object> args) {
        return peers(args.get("peers"));
    }

    @SdkOperation("easytier.isolation_port")
    public Object isolationPort(Map<String, Object> args) {
        return replace("bt", Integer.toString(EasyTierProcess.port(args.get("port"))));
    }

    @SdkOperation("easytier.isolation_confirm_rpc")
    public Object isolationConfirmRpc(Map<String, Object> args) {
        return rpc(args);
    }

    @SdkOperation("easytier.isolation_confirm_listener")
    public Object isolationConfirmListener(Map<String, Object> args) {
        return listener(args);
    }

    @SdkOperation("easytier.isolation_confirm_policy")
    public Object isolationConfirmPolicy(Map<String, Object> args) {
        return confirmPolicy(args);
    }

    private record Range(long start, long end) {}

    static long number(Object raw) {
        if (!(raw instanceof String text)) throw invalidAddress();
        String[] parts = text.split("\\.", -1);
        if (parts.length != 4) throw invalidAddress();
        long ip = 0;
        for (String part : parts) {
            if (!part.matches("0|[1-9][0-9]{0,2}")) throw invalidAddress();
            int octet = Integer.parseInt(part);
            if (octet > 255) throw invalidAddress();
            ip = (ip << 8) | octet;
        }
        return ip;
    }

    private static IllegalArgumentException invalidAddress() {
        return new IllegalArgumentException("An explicit unicast EasyTier IPv4 address is required");
    }

    static String format(long ip) {
        return "%d.%d.%d.%d".formatted(ip >> 24, (ip >> 16) & 255, (ip >> 8) & 255, ip & 255);
    }

    private static String address(Object raw) {
        long ip = number(raw);
        if (ip == 0 || (ip >> 24) == 127 || (ip >> 16) == 0xa9fe || (ip >> 28) == 14) throw invalidAddress();
        if ((ip >> 8) == 0x0a0002) throw new IllegalArgumentException("The EasyTier address overlaps the isolated NAT subnet");
        return format(ip);
    }

    private static Range range(Object raw) {
        if (!(raw instanceof String text)) throw invalidAddress();
        String[] parts = text.split("/", -1);
        if (parts.length > 2 || (parts.length == 2 && !parts[1].matches("[0-9]{1,2}"))) throw invalidAddress();
        int prefix = parts.length == 1 ? 32 : Integer.parseInt(parts[1]);
        if (prefix > 32) throw invalidAddress();
        long size = 1L << (32 - prefix);
        long start = number(parts[0]) & -size;
        return new Range(start, start + size);
    }

    private static List<String> exclusions(Object raw) {
        if (!(raw instanceof List<?> routes)) throw new IllegalArgumentException("Invalid EasyTier underlay routes");
        var ranges = new ArrayList<Range>();
        for (String cidr : NON_PUBLIC.strip().split("\\s+")) ranges.add(range(cidr));
        for (Object route : routes) {
            if (!(route instanceof Map<?, ?> entry)) throw new IllegalArgumentException("Invalid EasyTier underlay route");
            if (!"default".equals(entry.get("dst"))) ranges.add(range(entry.get("dst")));
        }
        return collapse(ranges);
    }

    private static List<String> collapse(List<Range> ranges) {
        if (ranges.isEmpty()) throw new IllegalArgumentException("Missing EasyTier underlay exclusions");
        ranges.sort(Comparator.comparingLong(Range::start));
        Range current = ranges.get(0);
        var cidrs = new ArrayList<String>();
        for (Range next : ranges.subList(1, ranges.size())) {
            if (next.start() <= current.end()) current = new Range(current.start(), Math.max(current.end(), next.end()));
            else {
                appendCidrs(cidrs, current);
                current = next;
            }
        }
        appendCidrs(cidrs, current);
        return cidrs;
    }

    private static void appendCidrs(List<String> out, Range range) {
        for (long current = range.start(); current < range.end();) {
            long alignment = current == 0 ? IPV4_LIMIT : Long.lowestOneBit(current);
            long length = Math.min(alignment, Long.highestOneBit(range.end() - current));
            out.add(format(current) + "/" + (32 - Long.numberOfTrailingZeros(length)));
            current += length;
        }
    }

    private static String policy(Map<String, Object> args) {
        if (!(args.get("excluded") instanceof List<?> excluded) || excluded.isEmpty()) {
            throw new IllegalArgumentException("Missing EasyTier underlay exclusions");
        }
        var ranges = excluded.stream().map(EasyTierIsolation::range).collect(java.util.stream.Collectors.toCollection(ArrayList::new));
        return FIREWALL.formatted(address(args.get("address")), String.join(", ", collapse(ranges)));
    }

    private static String peers(Object raw) {
        if (!(raw instanceof List<?> peers) || peers.size() > 32) throw new IllegalArgumentException("Invalid EasyTier peer list");
        var elements = new ArrayList<String>();
        for (Object entry : peers) {
            if (!(entry instanceof List<?> peer) || peer.size() != 2) throw invalidAddress();
            elements.add(address(peer.get(0)) + " . " + EasyTierProcess.port(peer.get(1)));
        }
        return replace("peer", String.join(", ", elements));
    }

    private static String replace(String set, String elements) {
        return "flush set inet " + TABLE + " " + set + "\n" + (elements.isEmpty()
                ? "" : "add element inet " + TABLE + " " + set + " { " + elements + " }\n");
    }

    private static boolean rpc(Map<String, Object> args) {
        var sockets = observations(args.get("listing"));
        if (sockets.isEmpty()) return false;
        int port = EasyTierProcess.port(args.get("port"));
        var addresses = Set.of("127.0.0.1:" + port, "127.0.0.1%lo:" + port);
        if (!sockets.stream().allMatch(line -> matches(line, addresses, args.get("owner")))) {
            throw new IllegalArgumentException("EasyTier management must listen exclusively on the namespace loopback");
        }
        return true;
    }

    private static boolean listener(Map<String, Object> args) {
        String address = address(args.get("address"));
        int port = EasyTierProcess.port(args.get("port"));
        boolean ready = false;
        if (args.get("devices") instanceof List<?> devices) {
            for (Object entry : devices) {
                if (entry instanceof Map<?, ?> device && device.get("addr_info") instanceof List<?> addresses) {
                    ready |= addresses.stream().anyMatch(info -> info instanceof Map<?, ?> row && address.equals(row.get("local")));
                }
            }
        }
        if (!ready) throw new IllegalArgumentException("EasyTier virtual address is absent from the dedicated TUN interface");
        var addresses = Set.of(address + ":" + port, address + "%" + TUN + ":" + port);
        if (!observations(args.get("listing")).stream().anyMatch(line -> matches(line, addresses, args.get("owner")))) {
            throw new IllegalArgumentException("The BT worker has no TCP listener at the announced EasyTier endpoint");
        }
        return true;
    }

    private static List<String> observations(Object value) {
        if (!(value instanceof String listing)) throw new IllegalArgumentException("Invalid EasyTier TCP listener list");
        return listing.lines().filter(line -> !line.isBlank()).toList();
    }

    private static boolean matches(String line, Set<String> addresses, Object owner) {
        String[] columns = line.strip().split("\\s+", 6);
        return columns.length > 3 && addresses.contains(columns[3]) && (owner == null
                || (owner instanceof Integer pid && pid > 0 && Pattern.compile("\\bpid=" + pid + ",").matcher(line).find()));
    }

    private static boolean confirmPolicy(Map<String, Object> args) {
        int port = EasyTierProcess.port(args.get("port"));
        var policies = new LinkedHashMap<Object, Object>();
        Object allowed = null;
        if (args.get("objects") instanceof List<?> objects) {
            for (Object object : objects) {
                if (!(object instanceof Map<?, ?> entry)) continue;
                if (entry.get("chain") instanceof Map<?, ?> chain) policies.put(chain.get("hook"), chain.get("policy"));
                if (entry.get("set") instanceof Map<?, ?> set && "bt".equals(set.get("name"))) allowed = set.get("elem");
            }
        }
        if (!List.of(port).equals(allowed) || !Map.of("input", "drop", "forward", "drop", "output", "drop").equals(policies)) {
            throw new IllegalArgumentException("The isolated firewall does not match the requested one-port policy");
        }
        return true;
    }
}
