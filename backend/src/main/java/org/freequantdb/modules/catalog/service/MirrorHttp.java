package org.freequantdb.modules.catalog.service;

import org.brotli.dec.BrotliInputStream;
import com.github.luben.zstd.ZstdInputStream;

import javax.net.ssl.HttpsURLConnection;
import java.io.IOException;
import java.io.InputStream;
import java.io.PushbackInputStream;
import java.net.Authenticator;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.PasswordAuthentication;
import java.net.Proxy;
import java.net.URI;
import java.util.Locale;
import java.util.Map;
import java.util.zip.GZIPInputStream;
import java.util.zip.Inflater;
import java.util.zip.InflaterInputStream;

/** One bounded HTTP mirror request. Successful streams can reuse the JDK connection pool. */
final class MirrorHttp implements AutoCloseable {
    private static final int TIMEOUT_MILLIS = 20_000;
    private final HttpURLConnection connection;
    private final int code;
    private boolean consumed;

    private MirrorHttp(HttpURLConnection connection, int code) {
        this.connection = connection;
        this.code = code;
    }

    static MirrorHttp get(URI uri, Map<String, String> headers) throws IOException {
        if (!("http".equals(uri.getScheme()) || "https".equals(uri.getScheme())) || uri.getHost() == null
                || uri.getUserInfo() != null || uri.getRawFragment() != null)
            throw new IllegalArgumentException("Catalog mirror requires an HTTP(S) host and cannot embed credentials");
        MirrorTargets.check(uri);
        var proxy = proxy(uri);
        var connection = (HttpURLConnection) (proxy == null ? uri.toURL().openConnection()
                : uri.toURL().openConnection(proxy.route()));
        if (connection instanceof HttpsURLConnection tls) MirrorTls.configure(tls);
        if (proxy != null && proxy.authentication() != null)
            connection.setAuthenticator(proxy.authentication());
        connection.setInstanceFollowRedirects(false);
        connection.setConnectTimeout(TIMEOUT_MILLIS);
        connection.setReadTimeout(TIMEOUT_MILLIS);
        connection.setRequestProperty("Accept-Encoding", "gzip, deflate");
        headers.forEach(connection::setRequestProperty);
        try {
            int code = connection.getResponseCode();
            if (code < 100) throw new IOException("Mirror connection closed without an HTTP response");
            return new MirrorHttp(connection, code);
        } catch (IOException | RuntimeException error) {
            connection.disconnect();
            throw error;
        }
    }

    int code() { return code; }
    boolean successful() { return code >= 200 && code < 300; }
    String header(String name) { return connection.getHeaderField(name); }

    InputStream stream() throws IOException {
        InputStream stream = connection.getInputStream();
        String encoding = header("Content-Encoding");
        if (encoding == null) return stream;
        try {
            String[] layers = encoding.toLowerCase(Locale.ROOT).split(",", 3);
            if (layers.length > 2) throw new IOException("Too many mirror content encoding layers");
            for (int i = layers.length - 1; i >= 0; i--) {
                stream = switch (layers[i].strip()) {
                    case "identity" -> stream;
                    case "gzip", "x-gzip" -> new GZIPInputStream(stream);
                    case "deflate" -> deflate(stream);
                    case "br" -> new BrotliInputStream(stream);
                    case "zstd" -> new ZstdInputStream(stream);
                    default -> throw new IOException("Unsupported mirror content encoding");
                };
            }
            return stream;
        } catch (IOException | RuntimeException error) {
            try { stream.close(); }
            catch (IOException cleanup) { error.addSuppressed(cleanup); }
            throw error;
        }
    }

    void consumed() { consumed = true; }

    void consumed(long length) throws IOException {
        String encoding = header("Content-Encoding");
        long expected = connection.getContentLengthLong();
        if ((encoding == null || encoding.equalsIgnoreCase("identity")) && expected >= 0 && expected != length)
            throw new IOException("Catalog mirror response ended before the declared length");
        consumed();
    }

    private static InputStream deflate(InputStream stream) throws IOException {
        var source = new PushbackInputStream(stream, 2);
        byte[] prefix = source.readNBytes(2);
        source.unread(prefix);
        boolean wrapped = prefix.length == 2 && (prefix[0] & 15) == 8
                && ((Byte.toUnsignedInt(prefix[0]) << 8) + Byte.toUnsignedInt(prefix[1])) % 31 == 0;
        var inflater = new Inflater(!wrapped);
        return new InflaterInputStream(source, inflater) {
            @Override public void close() throws IOException {
                try { super.close(); }
                finally { inflater.end(); }
            }
        };
    }

    void finishNotModified() throws IOException {
        try (var stream = connection.getInputStream()) {
            if (stream.read() == -1) consumed();
        }
    }

    @Override public void close() {
        if (!consumed) connection.disconnect();
    }

    private record Route(Proxy route, Authenticator authentication) {}
    private static final Route DIRECT = new Route(Proxy.NO_PROXY, null);

    private static Route proxy(URI uri) {
        String host = uri.getHost().toLowerCase(Locale.ROOT);
        int port = uri.getPort() < 0 ? ("https".equals(uri.getScheme()) ? 443 : 80) : uri.getPort();
        if (host.equals("localhost") || host.equals("[::1]") || host.startsWith("127.")) return DIRECT;
        String exclude = environment("no_proxy");
        if (exclude != null) {
            for (String value : exclude.split(",")) {
                String item = value.strip().toLowerCase(Locale.ROOT);
                if (item.equals("*")) return DIRECT;
                if (item.isEmpty()) continue;
                int colon = item.lastIndexOf(':');
                if (colon > item.lastIndexOf(']') && colon != -1 && item.substring(colon + 1).matches("[0-9]+")) {
                    if (!Integer.toString(port).equals(item.substring(colon + 1))) continue;
                    item = item.substring(0, colon);
                }
                if (item.startsWith(".")) item = item.substring(1);
                if (host.equals(item) || host.endsWith("." + item)) return DIRECT;
            }
        }
        String value = environment(uri.getScheme() + "_proxy");
        if (value == null || value.isBlank()) value = environment("all_proxy");
        if (value == null || value.isBlank()) return null;
        URI endpoint = URI.create(value.contains("://") ? value : "http://" + value);
        if (endpoint.getHost() == null) throw new IllegalArgumentException("Invalid HTTP proxy host");
        int proxyPort = endpoint.getPort() < 0 ? 80 : endpoint.getPort();
        Proxy.Type type = endpoint.getScheme().startsWith("socks") ? Proxy.Type.SOCKS : Proxy.Type.HTTP;
        var route = new Proxy(type, InetSocketAddress.createUnresolved(endpoint.getHost(), proxyPort));
        String identity = endpoint.getUserInfo();
        if (identity == null) return new Route(route, null);
        String[] credentials = identity.split(":", 2);
        var authentication = new Authenticator() {
            @Override protected PasswordAuthentication getPasswordAuthentication() {
                if (getRequestorType() != RequestorType.PROXY || getRequestingPort() != proxyPort
                        || !endpoint.getHost().equalsIgnoreCase(getRequestingHost())) return null;
                return new PasswordAuthentication(credentials[0], credentials.length == 2
                        ? credentials[1].toCharArray() : new char[0]);
            }
        };
        return new Route(route, authentication);
    }

    private static String environment(String name) {
        String local = System.getenv(name);
        return local == null ? System.getenv(name.toUpperCase(Locale.ROOT)) : local;
    }
}
