package org.freequantdb.infrastructure.torrent;

import com.sun.jna.Memory;
import com.sun.jna.Native;
import com.sun.jna.Platform;
import com.sun.jna.Pointer;
import com.sun.jna.ptr.IntByReference;
import com.sun.jna.win32.StdCallLibrary;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;

/** Confirm the exact native process, bound address, TCP port and LISTEN state when startup alerts were missed. */
final class NativeTcpListener {
    private NativeTcpListener() {}

    static boolean owns(String host, int port) throws IOException {
        if (port <= 0 || port > 65535) return false;
        byte[] address = InetAddress.getByName(host).getAddress();
        return Platform.isWindows() ? windows(address,port) : linux(address,port);
    }

    private static boolean linux(byte[] address, int port) throws IOException {
        // Linux renders each native-endian 32-bit word in /proc/net/tcp{,6}.
        byte[] words = address.clone();
        if (ByteOrder.nativeOrder() == ByteOrder.LITTLE_ENDIAN)
            for (int i = 0; i < words.length; i += 4) {
                for (int a = 0; a < 2; a++) {
                    byte value = words[i+a]; words[i+a] = words[i+3-a]; words[i+3-a] = value;
                }
            }
        String endpoint = HexFormat.of().withUpperCase().formatHex(words) + ":" + "%04X".formatted(port);
        var sockets = new HashSet<String>();
        var table = Path.of(address.length == 4 ? "/proc/self/net/tcp" : "/proc/self/net/tcp6");
        if (!Files.isReadable(table)) return false;
        try (var rows = Files.lines(table)) {
            rows.map(line -> line.trim().split("\\s+")).filter(row -> row.length > 9 && "0A".equals(row[3]) && endpoint.equals(row[1]))
                    .forEach(row -> sockets.add("socket:[" + row[9] + "]"));
        }
        if (sockets.isEmpty()) return false;
        try (var descriptions = Files.newDirectoryStream(Path.of("/proc/self/fd"))) {
            for (Path handle : descriptions) {
                try { if (sockets.contains(Files.readSymbolicLink(handle).toString())) return true; }
                catch (java.nio.file.NoSuchFileException closed) { /* Descriptor closed during enumeration. */ }
            }
        }
        return false;
    }

    private interface IpHelper extends StdCallLibrary {
        IpHelper LIB = Native.load("Iphlpapi",IpHelper.class);
        int GetExtendedTcpTable(Pointer table, IntByReference size, int sorted, int family, int kind, int reserved);
    }

    private static boolean windows(byte[] address, int port) {
        boolean v4 = address.length == 4;
        int family = v4 ? 2 : 23, rowSize = v4 ? 24 : 56;
        var size = new IntByReference();
        int status = IpHelper.LIB.GetExtendedTcpTable(null,size,0,family,3,0); // TCP_TABLE_OWNER_PID_LISTENER
        for (int retry = 0; status == 122 && size.getValue() >= 4 && retry < 3; retry++) {
            try (var table = new Memory(size.getValue())) {
                status = IpHelper.LIB.GetExtendedTcpTable(table,size,0,family,3,0);
                if (status != 0) continue;
                int count = table.getInt(0);
                for (int i = 0; i < count && 4L + (i + 1L) * rowSize <= table.size(); i++) {
                    long row = 4L + (long)i * rowSize, portAt = row + (v4 ? 8 : 20);
                    int bound = Byte.toUnsignedInt(table.getByte(portAt)) * 256 + Byte.toUnsignedInt(table.getByte(portAt + 1));
                    if (bound == port && table.getInt(row + (v4 ? 0 : 48)) == 2
                            && Integer.toUnsignedLong(table.getInt(row + rowSize - 4)) == ProcessHandle.current().pid()
                            && Arrays.equals(address,table.getByteArray(row + (v4 ? 4 : 0),address.length))) return true;
                }
            }
        }
        return false;
    }
}
