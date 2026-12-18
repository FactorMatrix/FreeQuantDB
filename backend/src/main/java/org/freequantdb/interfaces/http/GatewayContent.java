package org.freequantdb.interfaces.http;

import com.sun.net.httpserver.HttpExchange;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.zip.GZIPOutputStream;

public final class GatewayContent {
    private static final Map<String, String> TYPES = Map.of(
            "html", "text/html; charset=utf-8", "css", "text/css; charset=utf-8",
            "js", "text/javascript; charset=utf-8", "svg", "image/svg+xml", "png", "image/png",
            "woff2", "font/woff2", "txt", "text/plain; charset=utf-8");
    private static final Pattern RANGE = Pattern.compile("bytes=(\\d*)-(\\d*)");
    private static final Pattern VERSIONED_ASSET = Pattern.compile("assets/[a-z0-9-]+-[A-Z0-9]{8}\\.(js|css)");

    public static void headers(HttpExchange x, String path) {
        var h = x.getResponseHeaders();
        h.set("X-Content-Type-Options", "nosniff");
        h.set("Content-Security-Policy", "default-src 'self'; style-src 'self'; script-src 'self'; frame-ancestors 'none'");
        h.set("Referrer-Policy", "no-referrer");
        h.set("Cache-Control", "no-store");
    }

    public static void file(HttpExchange x, Path root, String name, boolean cached) throws IOException {
        Path candidate = root.resolve(name).normalize();
        if (!candidate.startsWith(root) || !Files.isRegularFile(candidate) || !candidate.toRealPath().startsWith(root)) {
            text(x, 404, "application/json", "{\"detail\":\"Not Found\"}");
            return;
        }
        String type = TYPES.getOrDefault(name.substring(name.lastIndexOf('.') + 1), "application/octet-stream");
        var headers = x.getResponseHeaders();
        boolean text = type.startsWith("text/") || type.equals("image/svg+xml");
        if (text) headers.set("Vary", "Accept-Encoding");
        if (cached) {
            headers.set("Cache-Control", VERSIONED_ASSET.matcher(name).matches()
                    ? "private, max-age=31536000, immutable" : "private, no-cache");
            String etag = "\"" + Long.toHexString(Files.size(candidate)) + "-" +
                    Long.toHexString(Files.getLastModifiedTime(candidate).toMillis()) + "\"";
            headers.set("ETag", etag);
            String prior = x.getRequestHeaders().getFirst("If-None-Match");
            if (prior != null && Arrays.stream(prior.split(",")).map(String::strip)
                    .anyMatch(tag -> tag.equals(etag) || tag.equals("W/" + etag) || tag.equals("*"))) {
                x.sendResponseHeaders(304, -1);
                return;
            }
        }
        byte[] data = Files.readAllBytes(candidate);
        headers.set("Accept-Ranges", "bytes");
        String range = x.getRequestHeaders().getFirst("Range");
        if (range != null) {
            var match = RANGE.matcher(range);
            try {
                if (!match.matches() || data.length == 0 || (match.group(1).isEmpty() && match.group(2).isEmpty())) {
                    throw new IllegalArgumentException();
                }
                long start = match.group(1).isEmpty() ? Math.max(0L, data.length - Long.parseLong(match.group(2))) :
                        Long.parseLong(match.group(1));
                long end = match.group(2).isEmpty() || match.group(1).isEmpty() ? data.length - 1L :
                        Math.min(Long.parseLong(match.group(2)), data.length - 1L);
                if (start > end) throw new IllegalArgumentException();
                headers.set("Content-Range", "bytes " + start + "-" + end + "/" + data.length);
                bytes(x, 206, type, Arrays.copyOfRange(data, (int) start, (int) end + 1), false);
            } catch (IllegalArgumentException e) {
                headers.set("Content-Range", "bytes */" + data.length);
                x.sendResponseHeaders(416, -1);
            }
        } else bytes(x, 200, type, data, text);
    }

    public static void text(HttpExchange x, int status, String type, String content) throws IOException {
        bytes(x, status, type, content.getBytes(StandardCharsets.UTF_8), false);
    }

    public static void bytes(HttpExchange x, int status, String type, byte[] data, boolean compress) throws IOException {
        var headers = x.getResponseHeaders();
        headers.set("Content-Type", type);
        if (compress && data.length >= 1024) {
            headers.set("Vary", "Accept-Encoding");
            if (gzipAccepted(x.getRequestHeaders().getFirst("Accept-Encoding"))) {
                var buffer = new ByteArrayOutputStream();
                try (var output = new GZIPOutputStream(buffer)) { output.write(data); }
                data = buffer.toByteArray();
                headers.set("Content-Encoding", "gzip");
            }
        }
        if (x.getRequestMethod().equals("HEAD") || data.length == 0) {
            headers.set("Content-Length", Integer.toString(data.length));
            x.sendResponseHeaders(status, -1);
        } else {
            x.sendResponseHeaders(status, data.length);
            x.getResponseBody().write(data);
        }
    }

    private static boolean gzipAccepted(String header) {
        if (header == null) return false;
        for (String item : header.toLowerCase(Locale.ROOT).split(",")) {
            String[] parts = item.trim().split("\\s*;\\s*");
            if (!"gzip".equals(parts[0])) continue;
            for (int i = 1; i < parts.length; i++) {
                if (parts[i].startsWith("q=")) {
                    try { return Double.parseDouble(parts[i].substring(2)) > 0; }
                    catch (NumberFormatException e) { return false; }
                }
            }
            return true;
        }
        return false;
    }
}
