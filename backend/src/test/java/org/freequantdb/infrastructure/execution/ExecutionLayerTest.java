package org.freequantdb.infrastructure.execution;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.freequantdb.infrastructure.metainfo.TorrentJobs;
import org.freequantdb.infrastructure.sqlite.MountedStorage;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.workbench.service.LocalCatalogScan;
import org.freequantdb.runtime.DataLocalWorker;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ExecutionLayerTest {
    @TempDir Path temp;
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void executionConfigValidatesAndBuildsSafeSshArgv() {
        assertFalse(ExecutionConfig.local().isSsh());
        var cfg = ExecutionConfig.fromSettings(Map.of(
                "execution_mode", "ssh",
                "ssh_host", "100.109.63.80",
                "ssh_port", 2222,
                "ssh_user", "quant",
                "ssh_key_path", "/home/u/.ssh/id_ed25519",
                "ssh_use_agent", false,
                "remote_root", "/data/fqdb",
                "worker_path", "/opt/fqdb/fqdb-core.jar",
                "io_concurrency", 2));
        assertTrue(cfg.isSsh());
        assertEquals("ssh:quant@100.109.63.80:2222", cfg.locationLabel());
        List<String> argv = cfg.buildSshCommand("echo 'hi'");
        assertTrue(argv.contains("BatchMode=yes"));
        assertTrue(argv.contains("IdentityAgent=none"));
        assertTrue(argv.contains("-p") && argv.contains("2222"));
        assertTrue(argv.contains("-i") && argv.contains("/home/u/.ssh/id_ed25519"));
        assertEquals("quant@100.109.63.80", argv.get(argv.size() - 2));

        assertThrows(RemoteExecutionException.class,
                () -> ExecutionConfig.fromSettings(Map.of("execution_mode", "ssh")).requireSshConfigured(true));
        assertThrows(RemoteExecutionException.class,
                () -> ExecutionConfig.fromSettings(Map.of(
                        "execution_mode", "ssh", "ssh_host", "-oProxyCommand=bad", "remote_root", "/data")).requireSshConfigured(false));
        assertThrows(RemoteExecutionException.class,
                () -> ExecutionConfig.fromSettings(Map.of(
                        "execution_mode", "ssh", "ssh_host", "10.0.0.1", "remote_root", "relative/path")).requireSshConfigured(false));
    }

    @Test
    void localExecutorDispatchesAndSshFailsExplicitlyWithoutFallback() {
        var local = new LocalExecutor(Map.of("ping", (payload, progress) -> Map.of("ok", true)));
        assertEquals("local", local.mode());
        assertEquals(Map.of("ok", true), local.execute("ping", Map.of(), Duration.ofSeconds(5)));

        var missing = ExecutionConfig.fromSettings(Map.of("execution_mode", "ssh"));
        var ssh = new SshExecutor(missing, mapper, "0.2.8");
        assertThrows(RemoteExecutionException.class,
                () -> ssh.execute("catalog.scan", Map.of(), Duration.ofSeconds(5), null));
    }

    @Test
    void workerMatchesLocalTorrentHashAndRejectsMismatchOrBadVersion() throws Exception {
        Path root = Files.createDirectories(temp.resolve("root"));
        Files.createDirectories(root.resolve(".state"));
        Files.createDirectories(root.resolve("catalog"));
        Path dataDir = Files.createDirectories(root.resolve("data/cn/stock/base/1d/2026/12"));
        Files.writeString(root.resolve(".state/root-id.json"), "\"root-token-123\"");
        Path sample = dataDir.resolve("20261224.parquet");
        byte[] bytes = "synthetic-parquet-content-for-data-local-worker".getBytes(StandardCharsets.UTF_8);
        Files.write(sample, bytes);
        String expectedSha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));

        var router = new ExecutionRouter(mapper);
        var worker = new DataLocalWorker(mapper, router, mock(LocalCatalogScan.class), mock(LocalCatalogFiles.class));

        // 1. Probe
        var probeFrames = invoke(worker, Map.of(
                "operation", "probe",
                "root", root.toString(),
                "payload", Map.of("expected_root_id", "root-token-123")));
        var probeData = lastResult(probeFrames);
        assertEquals(true, probeData.get("root_id_matches"));
        assertEquals(router.currentVersion(), probeData.get("worker_version"));
        assertNotNull(MountedStorage.inspect(root));

        // 2. Version mismatch rejected
        var mismatchFrames = invoke(worker, Map.of(
                "operation", "file.digest_batch",
                "root", root.toString(),
                "expected_version", "9.9.9",
                "payload", Map.of("paths", List.of("data/cn/stock/base/1d/2026/12/20261224.parquet"))));
        assertEquals("version_mismatch", mismatchFrames.get(mismatchFrames.size() - 1).get("code"));

        // 3. Root ID mismatch rejected
        var badRootFrames = invoke(worker, Map.of(
                "operation", "file.digest_batch",
                "root", root.toString(),
                "expected_version", router.currentVersion(),
                "payload", Map.of("expected_root_id", "wrong-token", "paths", List.of("data/cn/stock/base/1d/2026/12/20261224.parquet"))));
        assertEquals("bad_request", badRootFrames.get(badRootFrames.size() - 1).get("code"));

        // 4. torrent.create_batch matches TorrentJobs.create identically
        var localTorrent = TorrentJobs.create(sample, 262_144, "FreeQuantDB");
        var createFrames = invoke(worker, Map.of(
                "operation", "torrent.create_batch",
                "root", root.toString(),
                "expected_version", router.currentVersion(),
                "payload", Map.of(
                        "expected_root_id", "root-token-123",
                        "items", List.of(Map.of(
                                "path", "data/cn/stock/base/1d/2026/12/20261224.parquet",
                                "piece_size", 262_144,
                                "creator", "FreeQuantDB",
                                "include_sha256", true)))));
        @SuppressWarnings("unchecked")
        var created = ((List<Map<String, Object>>) lastResult(createFrames).get("results")).get(0);
        assertEquals("ok", created.get("status"));
        assertEquals(localTorrent.identity(), created.get("identity"));
        assertEquals(expectedSha, created.get("sha256"));
        assertEquals(Base64.getEncoder().encodeToString(localTorrent.bytes()), created.get("metadata"));

        // 5. publication.verify_batch validates BT pieces cleanly
        Path metaDir = Files.createDirectories(root.resolve(".state/history/" + localTorrent.identity()));
        Files.write(metaDir.resolve("20261224.parquet.btmeta"), localTorrent.bytes());
        var verifyFrames = invoke(worker, Map.of(
                "operation", "publication.verify_batch",
                "root", root.toString(),
                "expected_version", router.currentVersion(),
                "payload", Map.of(
                        "expected_root_id", "root-token-123",
                        "items", List.of(Map.of(
                                "id", localTorrent.identity(),
                                "file", "data/cn/stock/base/1d/2026/12/20261224.parquet",
                                "metadata_file", ".state/history/" + localTorrent.identity() + "/20261224.parquet.btmeta",
                                "size", bytes.length)))));
        @SuppressWarnings("unchecked")
        var verified = ((List<Map<String, Object>>) lastResult(verifyFrames).get("results")).get(0);
        assertEquals(true, verified.get("valid"));
        assertEquals("verified", verified.get("status"));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> invoke(DataLocalWorker worker, Map<String, Object> req) throws Exception {
        String line = mapper.writeValueAsString(req) + "\n";
        var baos = new ByteArrayOutputStream();
        try (var out = new PrintStream(baos, true, StandardCharsets.UTF_8);
             var in = new BufferedReader(new StringReader(line))) {
            worker.run(new String[]{"worker", "run"}, in, out);
        }
        return baos.toString(StandardCharsets.UTF_8).lines()
                .filter(l -> !l.isBlank())
                .map(l -> {
                    try { return (Map<String, Object>) mapper.readValue(l, Map.class); }
                    catch (Exception e) { throw new RuntimeException(e); }
                })
                .toList();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> lastResult(List<Map<String, Object>> frames) {
        var last = frames.get(frames.size() - 1);
        assertEquals("result", last.get("type"), () -> "Unexpected frame: " + last);
        return (Map<String, Object>) last.get("data");
    }
}
