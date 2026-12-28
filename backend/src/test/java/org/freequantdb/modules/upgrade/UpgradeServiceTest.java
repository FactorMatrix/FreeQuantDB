package org.freequantdb.modules.upgrade;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.sqlite.RootFileLock;
import org.freequantdb.modules.upgrade.service.HostUpdaterClient;
import org.freequantdb.modules.upgrade.service.ReleaseFeedClient;
import org.freequantdb.modules.upgrade.service.UpgradeService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class UpgradeServiceTest {
    @TempDir Path temp;
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void respectsCacheDegradesOnErrorsAndReconcilesStartup() throws Exception {
        AtomicInteger hits = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        String releaseUrl = "http://127.0.0.1:" + port + "/releases/latest";
        server.createContext("/releases/latest", exchange -> {
            int n = hits.incrementAndGet();
            if (n == 1) {
                byte[] body = """
                        {"tag_name":"v0.2.10","prerelease":false,"draft":false,
                         "published_at":"2026-12-28T00:00:00Z","html_url":"https://example.invalid/v0.2.10",
                         "body":"Bug fixes","assets":[]}
                        """.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("ETag", "\"etag-1\"");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            } else {
                exchange.sendResponseHeaders(500, -1);
            }
            exchange.close();
        });
        server.start();
        try {
            var feed = new ReleaseFeedClient(mapper) {
                @Override
                public FetchResult fetchLatest(String channel, String currentVersion, String etag)
                        throws IOException {
                    var conn = (java.net.HttpURLConnection) java.net.URI.create(releaseUrl).toURL().openConnection();
                    try {
                        int code = conn.getResponseCode();
                        if (code != 200) throw new IOException("HTTP " + code);
                        var node = mapper.readTree(conn.getInputStream());
                        return new FetchResult(false, conn.getHeaderField("ETag"),
                                new org.freequantdb.modules.upgrade.dto.UpgradeDtos.ReleaseInfo(
                                        "0.2.10", node.path("tag_name").asText(), false,
                                        node.path("published_at").asText(), node.path("html_url").asText(),
                                        node.path("body").asText(), null));
                    } finally {
                        conn.disconnect();
                    }
                }
            };
            var service = new UpgradeService(mapper, feed, new HostUpdaterClient(mapper), new AsyncOperations());
            Path root = Files.createDirectories(temp.resolve("data-root"));
            Files.createDirectories(root.resolve(".state/state"));
            Files.createDirectories(root.resolve(".state/logs"));

            var first = service.check(root, Map.of("upgrade_channel", "stable"), false, false);
            assertEquals("0.2.10", first.get("latest_version"));
            assertEquals(true, first.get("update_available"));
            assertEquals(1, hits.get());

            // Within 6h cache: must NOT hit network again.
            var cached = service.check(root, Map.of("upgrade_channel", "stable"), false, false);
            assertEquals("0.2.10", cached.get("latest_version"));
            assertEquals(1, hits.get());

            // Forced refresh hits network, encounters HTTP 500, and degrades gracefully keeping 0.2.10.
            var degraded = service.check(root, Map.of("upgrade_channel", "stable"), false, true);
            assertEquals(2, hits.get());
            assertEquals("0.2.10", degraded.get("latest_version"));
            assertNotNull(degraded.get("check_error"));

            // Startup reconciliation: target == current (0.2.9) transitions active upgrade to succeeded.
            Path progress = root.resolve(".state/state/upgrade.json");
            Files.writeString(progress, mapper.writeValueAsString(Map.of(
                    "state", "restarting",
                    "from_version", "0.2.8",
                    "target_version", service.currentVersion(),
                    "started_at", Instant.now().toString())));
            service.onStartup(root);
            var reconciled = mapper.readTree(progress.toFile());
            assertEquals("succeeded", reconciled.path("state").asText());

            // Startup reconciliation: dead helper and un-updated version transitions to failed.
            Files.writeString(progress, mapper.writeValueAsString(Map.of(
                    "state", "installing",
                    "from_version", "0.2.9",
                    "target_version", "0.9.9",
                    "helper_pid", 9999999,
                    "started_at", Instant.now().toString())));
            service.onStartup(root);
            var failed = mapper.readTree(progress.toFile());
            assertEquals("failed", failed.path("state").asText());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void rejectsConcurrentUpgradeWhenLockIsHeld() throws Exception {
        var service = new UpgradeService(
                mapper, new ReleaseFeedClient(mapper), new HostUpdaterClient(mapper), new AsyncOperations()) {
            @Override
            public org.freequantdb.modules.upgrade.model.InstallEnvironment environment(boolean container) {
                return new org.freequantdb.modules.upgrade.model.InstallEnvironment(
                        "pip", true, false, "python3", null, "python3 -m pip install -U fqdb", "test");
            }
        };
        Path root = Files.createDirectories(temp.resolve("locked-root"));
        Path lockFile = root.resolve(".state/state/upgrade.lock");
        Files.createDirectories(lockFile.getParent());
        try (var held = RootFileLock.acquire(lockFile, 0)) {
            assertThrows(IllegalStateException.class, () -> service.startUpgrade(
                    root, Map.of("upgrade_channel", "stable"), false, 0, "0.2.9", "stable", null));
        }
    }
}
