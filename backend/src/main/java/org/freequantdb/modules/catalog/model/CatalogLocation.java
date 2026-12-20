package org.freequantdb.modules.catalog.model;

import org.freequantdb.common.SdkOperation;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.net.URI;
import java.nio.file.*;
import java.util.*;
import java.util.regex.Pattern;

/** Canonical source identity for mirror transactions and lookups. */
@Service
public final class CatalogLocation {
    public static final String OFFICIAL = "https://raw.githubusercontent.com/FactorMatrix/FreeQuantDB/main/catalog/index.json";
    private static final Pattern SCHEME = Pattern.compile("^([a-zA-Z][a-zA-Z0-9+.-]*):");

    @SdkOperation("catalog.location")
    public Object catalogLocation(Map<String,Object> args) {
        return root((String) args.get("source"));
    }

    public static String defaultSource() {
        String value = System.getenv("FQDB_DEFAULT_CATALOG_SOURCE");
        return value == null || value.isBlank() ? OFFICIAL : value.strip();
    }

    public static String root(String value) {
        var scheme = SCHEME.matcher(value);
        if (scheme.find() && scheme.group(1).length() > 1) {
            String protocol = scheme.group(1).toLowerCase(Locale.ROOT);
            if (!Set.of("http","https").contains(protocol))
                throw new IllegalArgumentException("Catalog sources must be local paths or HTTP(S) URLs");
            URI uri;
            try { uri = URI.create(value.split("[?#]", 2)[0]); }
            catch (IllegalArgumentException bad) { throw new IllegalArgumentException("Invalid catalog URL"); }
            String host = uri.getHost();
            if (host == null || uri.getRawUserInfo() != null)
                throw new IllegalArgumentException("Catalog mirror requires a host and cannot embed credentials");
            if (host.equalsIgnoreCase("github.com") || host.equalsIgnoreCase("www.github.com"))
                throw new IllegalArgumentException("Use a GitHub Raw catalog URL, not a repository/blob HTML page");
            String path = uri.getRawPath().replaceFirst("/+$", "").replaceFirst("/index\\.json$", "");
            return protocol + "://" + uri.getRawAuthority() + path.replaceFirst("/+$", "");
        }
        if (value.startsWith("~/") || value.startsWith("~\\"))
            value = Path.of(System.getProperty("user.home")).resolve(value.substring(2)).toString();
        Path path = Path.of(value).toAbsolutePath().normalize();
        try {
            if (Files.exists(path)) path = path.toRealPath();
        } catch (IOException e) { throw new IllegalArgumentException("Cannot resolve local catalog", e); }
        return path.endsWith("index.json") ? path.getParent().toString() : path.toString();
    }

    public record Sync(String source, String defaultSource, String base, String archive, String prefix) {
        public boolean primary() { return source.equals(defaultSource); }
    }

    public static Sync sync(String source, String primary, Map<String,Object> transport) {
        String canonical = root(source);
        return new Sync(canonical, primary == null ? root(defaultSource()) : primary, (String)transport.getOrDefault("base", canonical),
                (String)transport.get("archive"), (String)transport.get("prefix"));
    }
}
