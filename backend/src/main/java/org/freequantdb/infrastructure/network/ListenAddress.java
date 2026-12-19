package org.freequantdb.infrastructure.network;

import java.util.regex.Pattern;

/** One literal bind address. The caller cannot supply a second native interface. */
public record ListenAddress(String ip, int port) {
    private static final Pattern ENDPOINT = Pattern.compile("(?:([0-9.]+)|\\[([0-9a-fA-F:.]+)\\]):([0-9]{1,5})");

    public ListenAddress {
        ip = IpAddress.canonical(ip);
        if (port < 0 || port > 65535) throw invalid();
    }

    public static ListenAddress parse(Object value) {
        if (!(value instanceof String text)) throw invalid();
        var match = ENDPOINT.matcher(text);
        if (!match.matches()) throw invalid();
        boolean ipv6 = match.group(2) != null;
        var address = new ListenAddress(match.group(ipv6 ? 2 : 1), Integer.parseInt(match.group(3)));
        if (address.ip.contains(":") != ipv6) throw invalid();
        return address;
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("BT listen address must be IPv4:PORT or [IPv6]:PORT, port 0..65535");
    }

    @Override public String toString() {
        return (ip.contains(":") ? "[" + ip + "]" : ip) + ":" + port;
    }
}
