package org.freequantdb.interfaces.http;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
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

    public static void headers(HttpServletResponse x) {
        x.setHeader("X-Content-Type-Options", "nosniff");
        x.setHeader("Content-Security-Policy", "default-src 'self'; style-src 'self'; script-src 'self'; frame-ancestors 'none'");
        x.setHeader("Referrer-Policy", "no-referrer");
        x.setHeader("Cache-Control", "no-store");
    }

    public static void file(HttpServletRequest request, HttpServletResponse x, String name, boolean cached) throws IOException {
        byte[] data;
        if (!name.matches("[a-zA-Z0-9_-]+(?:/[a-zA-Z0-9_-]+)*[.](html|js|css|svg|png|woff2|txt)")) {
            x.setStatus(404);
            return;
        }
        try (var stream = GatewayContent.class.getResourceAsStream("/workbench/" + name)) {
            if (stream == null) { x.setStatus(404); return; }
            data = stream.readAllBytes();
        }
        String type = TYPES.getOrDefault(name.substring(name.lastIndexOf('.') + 1), "application/octet-stream");
        boolean text = type.startsWith("text/") || type.equals("image/svg+xml");
        if (text) x.setHeader("Vary", "Accept-Encoding");
        if (cached) {
            x.setHeader("Cache-Control", VERSIONED_ASSET.matcher(name).matches()
                    ? "private, max-age=31536000, immutable" : "private, no-cache");
            String etag = "\"" + Integer.toHexString(Arrays.hashCode(data)) + "\"";
            x.setHeader("ETag", etag);
            String prior = request.getHeader("If-None-Match");
            if (prior != null && Arrays.stream(prior.split(",")).map(String::strip)
                    .anyMatch(tag -> tag.equals(etag) || tag.equals("W/" + etag) || tag.equals("*"))) {
                x.setStatus(304);
                return;
            }
        }

        x.setHeader("Accept-Ranges", "bytes");
        String range = request.getHeader("Range");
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
                x.setHeader("Content-Range", "bytes " + start + "-" + end + "/" + data.length);
                bytes(request, x, 206, type, Arrays.copyOfRange(data, (int) start, (int) end + 1), false);
            } catch (IllegalArgumentException e) {
                x.setHeader("Content-Range", "bytes */" + data.length);
                x.setStatus(416);
            }
        } else bytes(request, x, 200, type, data, text);
    }

    public static void text(HttpServletRequest request, HttpServletResponse x, int status, String type, String content) throws IOException {
        bytes(request, x, status, type, content.getBytes(StandardCharsets.UTF_8), false);
    }

    public static void bytes(HttpServletRequest request, HttpServletResponse x, int status, String type, byte[] data, boolean compress) throws IOException {
        x.setHeader("Content-Type", type);
        if (compress && data.length >= 1024) {
            x.setHeader("Vary", "Accept-Encoding");
            if (gzipAccepted(request.getHeader("Accept-Encoding"))) {
                var buffer = new ByteArrayOutputStream();
                try (var output = new GZIPOutputStream(buffer)) { output.write(data); }
                data = buffer.toByteArray();
                x.setHeader("Content-Encoding", "gzip");
            }
        }
        x.setStatus(status);
        x.setContentLength(data.length);
        if (!request.getMethod().equals("HEAD")) x.getOutputStream().write(data);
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
