package org.freequantdb.infrastructure.network;

import java.net.InetAddress;
import java.net.UnknownHostException;

/** Parse literal peer addresses without resolving host names and give IPv6 its canonical compressed spelling. */
public final class IpAddress {
    private IpAddress() {}
    private static final String INVALID = "Target must be an IPv4 or IPv6 address, not a host name or network";

    /** Keep the address family and optional IPv6 scope used by the host control allowlist. */
    public static String controlPeer(String raw) {
        if (!raw.equals(raw.strip()) || raw.contains("/")) throw new IllegalArgumentException(INVALID);
        String[] parts = raw.split("%", -1);
        if (parts.length > 2 || (parts.length == 2 && (parts[1].isEmpty() || !parts[0].contains(":"))))
            throw new IllegalArgumentException(INVALID);
        String ip = canonical(parts[0]);
        if (parts[0].contains(":") && ip.contains(".")) {
            String[] octets = ip.split("\\.");
            int high = Integer.parseInt(octets[0]) * 256 + Integer.parseInt(octets[1]);
            int low = Integer.parseInt(octets[2]) * 256 + Integer.parseInt(octets[3]);
            ip = "::ffff:" + Integer.toHexString(high) + ":" + Integer.toHexString(low);
        }
        return parts.length == 2 ? ip + "%" + parts[1] : ip;
    }

    public static String canonical(Object raw) {
        if (!(raw instanceof String value) || value.contains("%"))
            throw new IllegalArgumentException("Target must be an IPv4 or IPv6 address without a zone or port");
        String text = value.strip();
        if (text.contains(".")) {
            String suffix = text.substring(text.lastIndexOf(':') + 1);
            String[] parts = suffix.split("\\.", -1);
            if (parts.length != 4) throw new IllegalArgumentException(INVALID);
            for (String part : parts) if (!part.matches("0|[1-9][0-9]{0,2}") || Integer.parseInt(part) > 255)
                throw new IllegalArgumentException(INVALID);
            if (suffix.equals(text)) return text;
        }
        if (!text.contains(":") || !text.matches("[0-9A-Fa-f:.]+")) throw new IllegalArgumentException(INVALID);
        try {
            InetAddress address = InetAddress.getByName(text);
            byte[] bytes = address.getAddress();
            if (bytes.length == 4) return address.getHostAddress();
            int[] groups = new int[8];
            int start = -1, length = 1, zeros = 0;
            for (int i = 0; i < 8; i++) {
                groups[i] = Byte.toUnsignedInt(bytes[i * 2]) << 8 | Byte.toUnsignedInt(bytes[i * 2 + 1]);
                zeros = groups[i] == 0 ? zeros + 1 : 0;
                if (zeros > length) { start = i + 1 - zeros; length = zeros; }
            }
            var result = new StringBuilder();
            for (int i = 0; i < 8; i++) {
                if (i == start) { result.append("::"); i += length - 1; continue; }
                if (!result.isEmpty() && result.charAt(result.length() - 1) != ':') result.append(':');
                result.append(Integer.toHexString(groups[i]));
            }
            return result.toString();
        } catch (UnknownHostException invalid) { throw new IllegalArgumentException(INVALID); }
    }
}
