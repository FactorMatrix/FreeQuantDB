package org.freequantdb.modules.catalog.model;

import org.freequantdb.interfaces.sdk.ManagementDomain;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.net.URI;
import java.nio.file.*;
import java.util.*;
import java.util.regex.Pattern;

/** Canonical source identity for mirror transactions and lookups. */
@Service
public final class CatalogLocation implements ManagementDomain {
    public static final String OFFICIAL = "https://raw.githubusercontent.com/FactorMatrix/FreeQuantDB/main/catalog/index.json";
    private static final Pattern SCHEME = Pattern.compile("^([a-zA-Z][a-zA-Z0-9+.-]*):");

    public Set<String> operations() { return Set.of("catalog.location"); }

    public Object handle(String op, Map<String,Object> args) {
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

    public static Map<String,Object> sync(String directory, String source, String primary) {
        String base = root(source);
        return Map.of("root", directory, "source", base, "base", base, "default_source", primary,
                "primary", base.equals(primary), "official", base.equals(root(OFFICIAL)));
    }
}
