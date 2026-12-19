package org.freequantdb.infrastructure.metainfo;

import com.frostwire.jlibtorrent.AddTorrentParams;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.regex.Pattern;

/** Normalize a magnet only after proving that every exact topic names the same v1 swarm. */
public final class MagnetParser {
    private static final Pattern TOPIC = Pattern.compile("xt(?:\\.[0-9]*)?", Pattern.CASE_INSENSITIVE);
    private static final Pattern V1 = Pattern.compile("urn:btih:([0-9a-f]{40}|[a-z2-7]{32})", Pattern.CASE_INSENSITIVE);
    private MagnetParser() {}
    public record Result(String normalized, String identity) {}

    public static Result parse(Object input) {
        if (!(input instanceof String uri) || uri.codePointCount(0, uri.length()) > 16_384)
            throw new IllegalArgumentException("Invalid or oversized magnet link");
        int start = 0;
        while (start < uri.length() && uri.charAt(start) <= 0x20) start++;
        uri = uri.substring(start).replace("\t", "").replace("\r", "").replace("\n", "");
        if (uri.length() < 7 || !uri.regionMatches(true, 0, "magnet:", 0, 7))
            throw new IllegalArgumentException("Invalid magnet link");
        String value = uri.substring(7);
        int fragment = value.indexOf('#');
        if (fragment >= 0) {
            if (fragment != value.length() - 1) throw new IllegalArgumentException("Invalid magnet link");
            value = value.substring(0, fragment);
        }
        if (!value.isEmpty() && !value.startsWith("?")) throw new IllegalArgumentException("Invalid magnet link");
        String query = value.isEmpty() ? "" : value.substring(1);
        var topics = new ArrayList<String>();
        var options = new ArrayList<String>();
        for (String field : query.split("&", -1)) {
            int equals = field.indexOf('=');
            String name = equals < 0 ? field : field.substring(0, equals);
            String payload = equals < 0 ? "" : field.substring(equals + 1);
            if (!TOPIC.matcher(decode(name)).matches()) {
                if (!field.isEmpty()) options.add(field);
                continue;
            }
            var match = V1.matcher(decode(payload));
            if (!match.matches()) throw new IllegalArgumentException("Only valid v1 btih magnet hashes are supported");
            topics.add(match.group(1));
        }
        if (topics.isEmpty()) throw new IllegalArgumentException("Magnet requires one unambiguous v1 info-hash");
        String normalized = "magnet:?xt=urn:btih:" + topics.get(0);
        if (!options.isEmpty()) normalized += "&" + String.join("&", options);
        String identity = nativeIdentity(normalized);
        for (int i = 1; i < topics.size(); i++) {
            if (!identity.equals(nativeIdentity("magnet:?xt=urn:btih:" + topics.get(i))))
                throw new IllegalArgumentException("Magnet requires one unambiguous v1 info-hash");
        }
        return new Result(normalized, identity);
    }

    private static String nativeIdentity(String uri) {
        AddTorrentParams params = null;
        try {
            params = AddTorrentParams.parseMagnetUri(uri);
            var hashes = params.getInfoHashes();
            if (!hashes.hasV1() || hashes.hasV2()) throw new IllegalArgumentException("Invalid magnet hash");
            return hashes.getV1().toHex();
        } catch (IllegalArgumentException error) {
            throw new IllegalArgumentException("Invalid magnet link", error);
        } finally {
            if (params != null) params.swig().delete();
        }
    }

    private static String decode(String text) {
        var safe = new StringBuilder();
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '%' && (i + 2 >= text.length() || !hex(text.charAt(i + 1)) || !hex(text.charAt(i + 2))))
                safe.append("%25");
            else safe.append(c);
        }
        return URLDecoder.decode(safe.toString(), StandardCharsets.UTF_8);
    }

    private static boolean hex(char value) {
        return value >= '0' && value <= '9' || value >= 'a' && value <= 'f' || value >= 'A' && value <= 'F';
    }
}
