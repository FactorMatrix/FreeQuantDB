package org.freequantdb.modules.upgrade.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import org.freequantdb.modules.upgrade.dto.UpgradeDtos.ReleaseInfo;
import org.freequantdb.modules.upgrade.model.SemanticVersion;
import org.springframework.stereotype.Service;

/**
 * Queries GitHub Releases as the single authoritative source for version checks and notes.
 * Uses HttpURLConnection so it runs on the minimal jlink runtime (no java.net.http module needed).
 */
@Service
public class ReleaseFeedClient {
    public static final String DEFAULT_RELEASE_API_BASE =
            "https://api.github.com/repos/FactorMatrix/FreeQuantDB";
    public static final String DEFAULT_PYPI_BASE = "https://pypi.org";

    private static final int CONNECT_TIMEOUT_MS = 5000;
    private static final int READ_TIMEOUT_MS = 10000;
    private static final int MAX_BODY_BYTES = 2 * 1024 * 1024;

    private final ObjectMapper mapper;

    public ReleaseFeedClient(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public record FetchResult(boolean notModified, String etag, ReleaseInfo release) {}

    public FetchResult fetchLatest(String channel, String currentVersion, String etag)
            throws IOException {
        String apiBase = envBase("FQDB_RELEASE_API_BASE", DEFAULT_RELEASE_API_BASE);
        boolean beta = "beta".equalsIgnoreCase(channel);
        String url = beta ? apiBase + "/releases?per_page=15" : apiBase + "/releases/latest";
        HttpURLConnection conn = openGet(url, "application/vnd.github+json", "FreeQuantDB/" + currentVersion, etag);
        try {
            int status = conn.getResponseCode();
            String newEtag = conn.getHeaderField("ETag");
            if (status == 304) {
                return new FetchResult(true, etag, null);
            }
            if (status == 404 && !beta) {
                return new FetchResult(false, newEtag, null);
            }
            if (status / 100 != 2) {
                throw new IOException("GitHub Releases API returned HTTP " + status);
            }
            JsonNode root = mapper.readTree(readBody(conn.getInputStream()));
            ReleaseInfo selected = beta ? selectBest(root, true) : parseRelease(root, false);
            return new FetchResult(false, newEtag, selected);
        } finally {
            conn.disconnect();
        }
    }

    /** Verifies that the requested release artifact actually exists in the target channel before upgrading. */
    public void verifyChannelAvailable(String mode, String version, ReleaseInfo release)
            throws IOException {
        SemanticVersion parsed = SemanticVersion.parse(version);
        if ("pip".equals(mode)) {
            String pypiBase = envBase("FQDB_PYPI_BASE", DEFAULT_PYPI_BASE);
            String url = pypiBase + "/pypi/fqdb/" + parsed.canonical() + "/json";
            HttpURLConnection conn = openGet(url, "application/json", "FreeQuantDB/" + parsed.canonical(), null);
            try {
                int status = conn.getResponseCode();
                if (status != 200) {
                    throw new IOException("PyPI 尚未发布 fqdb==" + parsed.canonical() + " (HTTP " + status + ")");
                }
                JsonNode doc = mapper.readTree(readBody(conn.getInputStream()));
                JsonNode urls = doc.path("urls");
                if (!urls.isArray() || urls.isEmpty()) {
                    throw new IOException("PyPI 上 fqdb==" + parsed.canonical() + " 缺少可用安装包");
                }
                boolean hasValidDigest = false;
                for (JsonNode item : urls) {
                    String sha = item.path("digests").path("sha256").asText("");
                    if (sha.matches("^[0-9a-fA-F]{64}$")) {
                        hasValidDigest = true;
                        break;
                    }
                }
                if (!hasValidDigest) {
                    throw new IOException("PyPI 安装包缺少有效 sha256 校验值");
                }
            } finally {
                conn.disconnect();
            }
            return;
        }
        if ("docker".equals(mode) && release != null && release.releaseJsonUrl() != null) {
            HttpURLConnection conn = openGet(release.releaseJsonUrl(), "application/json", "FreeQuantDB/" + parsed.canonical(), null);
            try {
                int status = conn.getResponseCode();
                if (status != 200) {
                    throw new IOException("无法读取发布清单 release.json (HTTP " + status + ")");
                }
                JsonNode manifest = mapper.readTree(readBody(conn.getInputStream()));
                String manifestVersion = manifest.path("version").asText("");
                if (!manifestVersion.isEmpty() && !SemanticVersion.parse(manifestVersion).equals(parsed)) {
                    throw new IOException("release.json 版本与目标版本不一致：" + manifestVersion);
                }
            } finally {
                conn.disconnect();
            }
        }
    }

    private static HttpURLConnection openGet(String url, String accept, String userAgent, String etag)
            throws IOException {
        HttpURLConnection conn = (HttpURLConnection) URI.create(url).toURL().openConnection();
        conn.setRequestMethod("GET");
        conn.setInstanceFollowRedirects(true);
        conn.setConnectTimeout(CONNECT_TIMEOUT_MS);
        conn.setReadTimeout(READ_TIMEOUT_MS);
        conn.setRequestProperty("Accept", accept);
        conn.setRequestProperty("User-Agent", userAgent);
        if (etag != null && !etag.isBlank()) conn.setRequestProperty("If-None-Match", etag);
        return conn;
    }

    private static String readBody(InputStream stream) throws IOException {
        try (InputStream in = stream) {
            byte[] bytes = in.readNBytes(MAX_BODY_BYTES + 1);
            if (bytes.length > MAX_BODY_BYTES) throw new IOException("Response exceeds 2 MiB limit");
            return new String(bytes, StandardCharsets.UTF_8);
        }
    }

    private ReleaseInfo selectBest(JsonNode list, boolean allowPrerelease) {
        if (list == null || !list.isArray()) return null;
        ReleaseInfo best = null;
        SemanticVersion bestVer = null;
        for (JsonNode node : list) {
            ReleaseInfo candidate = parseRelease(node, allowPrerelease);
            if (candidate == null) continue;
            SemanticVersion ver = SemanticVersion.parse(candidate.version());
            if (bestVer == null || ver.compareTo(bestVer) > 0) {
                bestVer = ver;
                best = candidate;
            }
        }
        return best;
    }

    private ReleaseInfo parseRelease(JsonNode node, boolean allowPrerelease) {
        if (node == null || !node.isObject()) return null;
        if (node.path("draft").asBoolean(false)) return null;
        boolean prerelease = node.path("prerelease").asBoolean(false);
        if (prerelease && !allowPrerelease) return null;
        String tag = node.path("tag_name").asText("").strip();
        if (tag.isEmpty()) return null;
        SemanticVersion parsed;
        try {
            parsed = SemanticVersion.parse(tag);
        } catch (IllegalArgumentException ignored) {
            return null;
        }
        if (parsed.isPrerelease() && !allowPrerelease) return null;
        String releaseJsonUrl = null;
        JsonNode assets = node.path("assets");
        if (assets.isArray()) {
            for (JsonNode asset : assets) {
                if ("release.json".equals(asset.path("name").asText(""))) {
                    String dl = asset.path("browser_download_url").asText("").strip();
                    if (!dl.isEmpty()) releaseJsonUrl = dl;
                    break;
                }
            }
        }
        String notes = node.path("body").asText("");
        if (notes.length() > 16000) notes = notes.substring(0, 16000);
        return new ReleaseInfo(
                parsed.canonical(),
                tag,
                prerelease || parsed.isPrerelease(),
                node.path("published_at").asText(null),
                node.path("html_url").asText(null),
                notes,
                releaseJsonUrl);
    }

    private static String envBase(String key, String fallback) {
        String value = System.getenv(key);
        if (value == null || value.isBlank()) return fallback;
        String trimmed = value.strip();
        while (trimmed.endsWith("/")) trimmed = trimmed.substring(0, trimmed.length() - 1);
        return trimmed;
    }
}
