package org.freequantdb.modules.upgrade.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.stereotype.Service;

/** Talks to the optional host-side Docker upgrade helper over a Unix domain socket. */
@Service
public class HostUpdaterClient {
    private static final TypeReference<Map<String, Object>> OBJECT = new TypeReference<>() {};
    private static final int MAX_RESPONSE_BYTES = 65536;

    private final ObjectMapper mapper;

    public HostUpdaterClient(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public Map<String, Object> status(Path socket) throws IOException {
        return exchange(socket, Map.of("action", "status"));
    }

    public Map<String, Object> startUpgrade(Path socket, String version, String channel) throws IOException {
        var payload = new LinkedHashMap<String, Object>();
        payload.put("action", "upgrade");
        payload.put("version", version);
        payload.put("channel", channel);
        return exchange(socket, payload);
    }

    private Map<String, Object> exchange(Path socket, Map<String, Object> payload) throws IOException {
        UnixDomainSocketAddress address = UnixDomainSocketAddress.of(socket);
        try (SocketChannel channel = SocketChannel.open(StandardProtocolFamily.UNIX)) {
            channel.connect(address);
            byte[] line = (mapper.writeValueAsString(payload) + "\n").getBytes(StandardCharsets.UTF_8);
            ByteBuffer out = ByteBuffer.wrap(line);
            while (out.hasRemaining()) channel.write(out);
            channel.shutdownOutput();
            ByteBuffer buf = ByteBuffer.allocate(4096);
            var baos = new java.io.ByteArrayOutputStream();
            while (baos.size() < MAX_RESPONSE_BYTES) {
                buf.clear();
                int read = channel.read(buf);
                if (read < 0) break;
                buf.flip();
                byte[] chunk = new byte[read];
                buf.get(chunk);
                int nl = -1;
                for (int i = 0; i < chunk.length; i++) {
                    if (chunk[i] == '\n') { nl = i; break; }
                }
                if (nl >= 0) {
                    baos.write(chunk, 0, nl);
                    break;
                }
                baos.write(chunk);
            }
            if (baos.size() == 0) throw new IOException("宿主机升级助手未返回响应");
            Map<String, Object> decoded = mapper.readValue(baos.toByteArray(), OBJECT);
            if (decoded == null) throw new IOException("宿主机升级助手返回了空响应");
            return decoded;
        }
    }
}
