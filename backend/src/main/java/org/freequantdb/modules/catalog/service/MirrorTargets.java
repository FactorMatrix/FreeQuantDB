package org.freequantdb.modules.catalog.service;

import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.util.Arrays;

/** Apply the same destination policy to catalog objects, archives and redirected requests. */
final class MirrorTargets {
    private MirrorTargets() {}

    static void check(URI uri) throws IOException {
        String allowed = System.getenv().getOrDefault("FQDB_PRIVATE_MIRRORS", "");
        for (var address : InetAddress.getAllByName(uri.getHost()))
            if (!permitted(address, allowed))
                throw new IOException("Private catalog mirror address is not allowed");
    }

    static boolean permitted(InetAddress address, String allowed) {
        byte[] ip = address.getAddress();
        int first = ip[0] & 255, second = ip[1] & 255;
        if (address.isAnyLocalAddress() || address.isLinkLocalAddress() || address.isMulticastAddress()
                || ip.length == 4 && (first == 0 || first >= 240)) return false;
        boolean restricted = address.isSiteLocalAddress() || address.isLoopbackAddress()
                || ip.length == 16 && (first & 0xfe) == 0xfc
                || ip.length == 4 && first == 100 && second >= 64 && second < 128;
        if (!restricted) return true;
        for (String item : allowed.split(",")) {
            String literal = item.strip();
            if (!literal.matches("[0-9.]+|[a-fA-F0-9.]*:[a-fA-F0-9:.]*")) continue;
            try {
                if (Arrays.equals(ip, InetAddress.getByName(literal).getAddress())) return true;
            } catch (java.net.UnknownHostException invalid) { /* ignore invalid literals */ }
        }
        return false;
    }
}
