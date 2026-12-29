package org.freequantdb.common;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Single compiled source of truth for the FreeQuantDB artifact version and wire protocol version,
 * populated from {@code backend/pom.xml} via Maven resource filtering into
 * {@code fqdb-build.properties}.
 */
public final class BuildMetadata {
    public static final int PROTOCOL_VERSION = 2;

    private static final String VERSION;
    private static final int PARSED_PROTOCOL_VERSION;

    static {
        Properties props = new Properties();
        try (InputStream in = BuildMetadata.class.getResourceAsStream("/fqdb-build.properties")) {
            if (in != null) props.load(in);
        } catch (IOException ignored) {
            // Fall back to JAR manifest / defaults below.
        }
        String rawVersion = props.getProperty("version", "").strip();
        if (rawVersion.isEmpty() || rawVersion.startsWith("@")) {
            String impl = BuildMetadata.class.getPackage().getImplementationVersion();
            rawVersion = impl == null ? "0.0.0-dev" : impl.strip();
        }
        VERSION = rawVersion.replaceFirst("^v", "");
        int proto = PROTOCOL_VERSION;
        String rawProto = props.getProperty("protocol_version", "").strip();
        if (!rawProto.isEmpty()) {
            try {
                proto = Integer.parseInt(rawProto);
            } catch (NumberFormatException ignored) {
                proto = PROTOCOL_VERSION;
            }
        }
        PARSED_PROTOCOL_VERSION = proto;
    }

    private BuildMetadata() {}

    /** Return the canonical build version (honoring {@code FQDB_VERSION_OVERRIDE} when set). */
    public static String version() {
        String override = System.getenv("FQDB_VERSION_OVERRIDE");
        if (override != null && !override.isBlank()) {
            return override.strip().replaceFirst("^v", "");
        }
        String impl = BuildMetadata.class.getPackage().getImplementationVersion();
        if (impl != null && !impl.isBlank()) {
            return impl.strip().replaceFirst("^v", "");
        }
        return VERSION;
    }

    /** Return the compiled artifact version ignoring environment overrides. */
    public static String buildVersion() {
        return VERSION;
    }

    /** Return the HTTP/stdio/worker management protocol version for compatibility handshakes. */
    public static int protocolVersion() {
        return PARSED_PROTOCOL_VERSION;
    }
}
