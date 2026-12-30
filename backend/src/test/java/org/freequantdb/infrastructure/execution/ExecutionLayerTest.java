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
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageTypeParser;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.metainfo.SinglePassTorrentHash;
import org.freequantdb.infrastructure.metainfo.TorrentJobs;
import org.freequantdb.infrastructure.metainfo.TorrentValidation;
import org.freequantdb.infrastructure.sqlite.MountedStorage;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.model.InventoryRevisions;
import org.freequantdb.modules.catalog.service.CatalogSyncPolicy;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.market.service.MarketDefinitions;
import org.freequantdb.modules.publication.service.PublicationVerifier;
import org.freequantdb.modules.seeding.service.SeedInventory;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;
import org.freequantdb.modules.storage.repository.InventoryStorage;
import org.freequantdb.modules.storage.repository.InventoryVerificationStorage;
import org.freequantdb.modules.storage.repository.LocalRemovalStorage;
import org.freequantdb.modules.storage.repository.RegistryStorage;
import org.freequantdb.modules.storage.service.LocalArchiveAggregator;
import org.freequantdb.modules.storage.service.LocalCatalogScan;
import org.freequantdb.modules.storage.service.LocalPackageAdoption;
import org.freequantdb.modules.storage.service.LocalRemovalFiles;
import org.freequantdb.modules.storage.service.SnapshotFiles;
import org.freequantdb.modules.validation.service.CatalogPackageHash;
import org.freequantdb.modules.validation.service.FileIntegrityValidator;
import org.freequantdb.modules.validation.service.PackageInspection;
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
    void unifiedRouterExecutesLocallyAndNeverSilentlyFallsBackOnSshFailure() throws Exception {
        Path root = Files.createDirectories(temp.resolve("router-root"));
        var router = new ExecutionRouter(mapper);

        var localResult = router.execute(
                ExecutionConfig.local(), root, "demo.op", Map.of("k", "v"), Duration.ofSeconds(5), null,
                (r, payload, conc, progress) -> Map.of("ok", true, "conc", conc, "k", payload.get("k")));
        assertEquals(true, localResult.get("ok"));
        assertEquals(1, localResult.get("conc"));
        assertEquals("v", localResult.get("k"));

        // SSH mode with missing host must throw RemoteExecutionException and NEVER invoke localHandler.
        var missing = ExecutionConfig.fromSettings(Map.of("execution_mode", "ssh"));
        assertThrows(RemoteExecutionException.class, () -> router.execute(
                missing, root, "catalog.scan", Map.of(), Duration.ofSeconds(5), null,
                (r, payload, conc, progress) -> {
                    fail("SSH failure must NEVER fall back to local handler");
                    return Map.of();
                }));

        // resolveConfig reads .state/config.json automatically.
        Files.createDirectories(root.resolve(".state"));
        Files.writeString(root.resolve(".state/config.json"),
                mapper.writeValueAsString(Map.of("execution_mode", "ssh", "ssh_host", "10.0.0.2",
                        "remote_root", "/srv/data", "worker_path", "/opt/fqdb.jar", "io_concurrency", 4)));
        router.invalidateConfig(root);
        var resolved = router.resolveConfig(root, null);
        assertTrue(resolved.isSsh());
        assertEquals(4, resolved.ioConcurrency());
        assertEquals("10.0.0.2", resolved.sshHost());
        assertTrue(ExecutionRouter.shouldExecuteRemotely(resolved, root),
                "Different remote_root must still route over SSH");

        // Same local physical filesystem (same inode as remote_root) automatically bypasses loopback SSH!
        var sameNodeSsh = ExecutionConfig.fromSettings(Map.of(
                "execution_mode", "ssh",
                "ssh_host", "10.0.0.2",
                "remote_root", root.toRealPath().toString(),
                "worker_path", "/opt/fqdb.jar",
                "io_concurrency", 3));
        assertFalse(ExecutionRouter.shouldExecuteRemotely(sameNodeSsh, root),
                "Same local physical filesystem must execute locally without loopback SSH");
        var bypassed = router.execute(
                sameNodeSsh, root, "demo.op", Map.of("k", "local-fast"), Duration.ofSeconds(5), null,
                (r, payload, conc, progress) -> Map.of("ran_locally", true, "conc", conc, "k", payload.get("k")));
        assertEquals(true, bypassed.get("ran_locally"));
        assertEquals(3, bypassed.get("conc"), "Local execution still honors configured io_concurrency");
        assertEquals("local-fast", bypassed.get("k"));
    }

    @Test
    void detectsCrossArchJarSupportAndPreventsDeployingMismatchedPlatformJar() throws Exception {
        assertEquals("linux-x86_64", ExecutionRouter.normalizePlatform("Linux", "amd64"));
        assertEquals("linux-x86_64", ExecutionRouter.normalizePlatform("Linux", "x86_64"));
        assertEquals("linux-aarch64", ExecutionRouter.normalizePlatform("Linux", "arm64"));
        assertEquals("linux-aarch64", ExecutionRouter.normalizePlatform("Linux", "aarch64"));
        assertEquals("darwin-aarch64", ExecutionRouter.normalizePlatform("Mac OS X", "aarch64"));
        assertEquals("windows-x86_64", ExecutionRouter.normalizePlatform("Windows 11", "amd64"));

        Path dir = Files.createDirectories(temp.resolve("jars"));
        Path armOnlyJar = createSyntheticFatJar(dir.resolve("fqdb-core.jar"),
                List.of("org/xerial/snappy/native/Linux/aarch64/libsnappyjava.so"),
                List.of("linux/aarch64/libzstd-jni.so"));
        Path x86Jar = createSyntheticFatJar(dir.resolve("fqdb-core-linux-x86_64.jar"),
                List.of("org/xerial/snappy/native/Linux/x86_64/libsnappyjava.so"),
                List.of("linux/amd64/libzstd-jni.so"));

        var router = new ExecutionRouter(mapper);
        assertTrue(router.jarSupportsPlatform(armOnlyJar, "linux-aarch64"));
        assertFalse(router.jarSupportsPlatform(armOnlyJar, "linux-x86_64"));
        assertTrue(router.jarSupportsPlatform(x86Jar, "linux-x86_64"));
        assertFalse(router.jarSupportsPlatform(x86Jar, "linux-aarch64"));

        // Sibling matching platform JAR is automatically resolved when current JAR is a different arch!
        assertEquals(x86Jar, router.resolveWorkerJar(armOnlyJar, "linux-x86_64"));

        // When no matching JAR exists for target platform, resolveWorkerJar returns null (refuses mismatch).
        Files.delete(x86Jar);
        assertNull(router.resolveWorkerJar(armOnlyJar, "linux-x86_64"));
    }

    @Test
    void workerExecutesAllUnifiedDataSideOperationsIdenticallyToLocalMode() throws Exception {
        Path root = Files.createDirectories(temp.resolve("root"));
        Files.createDirectories(root.resolve(".state/state"));
        Files.createDirectories(root.resolve(".state/history"));
        Files.createDirectories(root.resolve(".state/commits"));
        Files.createDirectories(root.resolve("catalog"));
        Path dataDir = Files.createDirectories(root.resolve("data/cn/stock/base/1d/2026/12"));
        Files.writeString(root.resolve(".state/root-id.json"), "\"root-token-123\"");

        Path sample = dataDir.resolve("20261224.parquet");
        var schema = MessageTypeParser.parseMessageType("""
                message m {
                  optional binary instrument (STRING);
                  optional int32 trading_date (DATE);
                  optional double close;
                }
                """);
        try (var writer = ExampleParquetWriter.builder(new LocalOutputFile(sample))
                .withConf(new PlainParquetConfiguration()).withType(schema).build()) {
            var row = new SimpleGroup(schema);
            row.add("instrument", "000001.XSHE");
            row.add("trading_date", (int) LocalDate.of(2026, 12, 24).toEpochDay());
            row.add("close", 12.34);
            writer.write(row);
        }
        byte[] bytes = Files.readAllBytes(sample);
        String expectedSha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        var localTorrent = TorrentJobs.create(sample, 262_144, "FreeQuantDB");

        // Write catalog index + package descriptor
        Path scopeCatalog = Files.createDirectories(root.resolve("catalog/cn/stock/base/1d"));
        Files.writeString(scopeCatalog.resolve("index.json"), mapper.writeValueAsString(Map.of(
                "schema_version", 6, "name", "cn/stock/base/1d",
                "instrument_column", "instrument", "time_column", "trading_date",
                "fields", List.of("instrument", "trading_date", "close"))));
        Path descFile = Files.createDirectories(scopeCatalog.resolve("2026/12")).resolve("20261224.parquet.json");
        Files.writeString(descFile, mapper.writeValueAsString(Map.of(
                "start_date", "2026-12-24", "end_date", "2026-12-24",
                "rows", 1, "instruments", 1, "data_days", 1,
                "size_bytes", bytes.length, "sha256", expectedSha,
                "magnet", "magnet:?xt=urn:btih:" + localTorrent.identity() + "&dn=20261224.parquet",
                "daily_rows", Map.of("2026-12-24", 1))));

        // Wire real unified services (zero mocks for data-side business ops!)
        var router = new ExecutionRouter(mapper);
        var jobs = new AsyncOperations();
        var revisions = new InventoryRevisions();
        var definitions = new MarketDefinitions(mapper);
        var registryStorage = new RegistryStorage(mapper, definitions);
        Path db = root.resolve(".state/state/index.sqlite3");
        registryStorage.registryInitialize(Map.of("path", db.toString()));
        var invQuery = new InventoryQueryStorage(mapper, revisions);
        var invWrite = new InventoryStorage(mapper, revisions);
        var invVerify = new InventoryVerificationStorage(revisions);
        var catalogFiles = new LocalCatalogFiles(mapper, new CatalogSyncPolicy(), jobs);
        var validator = new FileIntegrityValidator();
        var removalFiles = new LocalRemovalFiles(new LocalRemovalStorage(mapper), jobs, mapper, router);
        var snapshots = new SnapshotFiles(
                jobs, invQuery, invVerify, invWrite, revisions, removalFiles, mapper, definitions, registryStorage);
        var adoption = new LocalPackageAdoption(catalogFiles, invQuery, invVerify, snapshots, validator, router);
        var aggregator = new LocalArchiveAggregator(
                catalogFiles, invQuery, invVerify, snapshots, adoption, validator, router, jobs);
        var seedInv = new SeedInventory(invQuery, null, mapper, jobs, null, null, router);
        var pkgHash = new CatalogPackageHash(catalogFiles, invQuery, jobs, router, validator);
        var pubVerifier = new PublicationVerifier(invQuery, router, validator);
        var worker = new DataLocalWorker(
                mapper, router, mock(LocalCatalogScan.class), adoption, aggregator, removalFiles,
                seedInv, pkgHash, pubVerifier, validator, mock(PackageInspection.class),
                mock(org.freequantdb.modules.query.service.DescriptorReadService.class),
                mock(org.freequantdb.modules.catalog.service.CatalogMirrorSync.class),
                mock(org.freequantdb.modules.catalog.service.CatalogTransactions.class));

        // 1. Probe (includes codecs_ok and platform)
        var probeFrames = invoke(worker, Map.of(
                "operation", "probe",
                "root", root.toString(),
                "payload", Map.of("expected_root_id", "root-token-123")));
        var probeData = lastResult(probeFrames);
        assertEquals(true, probeData.get("root_id_matches"));
        assertEquals(true, probeData.get("codecs_ok"));
        assertEquals(router.currentVersion(), probeData.get("worker_version"));
        assertEquals(ExecutionRouter.localPlatform(), probeData.get("platform"));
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
                "payload", Map.of("expected_root_id", "wrong-token",
                        "paths", List.of("data/cn/stock/base/1d/2026/12/20261224.parquet"))));
        assertEquals("bad_request", badRootFrames.get(badRootFrames.size() - 1).get("code"));

        // 4. torrent.create_batch matches TorrentJobs.create info_hash & passes native TorrentValidation
        var createFrames = invoke(worker, Map.of(
                "operation", "torrent.create_batch",
                "root", root.toString(),
                "io_concurrency", 2,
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
        byte[] workerMeta = Base64.getDecoder().decode((String) created.get("metadata"));
        TorrentValidation.checkedMetadata(workerMeta, localTorrent.identity(), "20261224.parquet", bytes.length, false);
        assertTrue(TorrentJobs.verify(sample, workerMeta));

        // 5. package.adopt_batch verifies in 1 pass, materializes immutable snapshot + .btmeta, and streams progress
        var adoptFrames = invoke(worker, Map.of(
                "operation", "package.adopt_batch",
                "root", root.toString(),
                "io_concurrency", 2,
                "expected_version", router.currentVersion(),
                "payload", Map.of(
                        "expected_root_id", "root-token-123",
                        "active_by_file", Map.of())));
        var adoptRes = lastResult(adoptFrames);
        assertEquals(1, ((Number) adoptRes.get("adopted")).intValue());
        assertEquals(0, ((Number) adoptRes.get("cached")).intValue());
        assertEquals(bytes.length, ((Number) adoptRes.get("bytes_read")).longValue());
        assertTrue(Files.isRegularFile(root.resolve(".state/history/" + localTorrent.identity() + "/20261224.parquet")));
        assertTrue(Files.isRegularFile(root.resolve(".state/history/" + localTorrent.identity() + "/20261224.parquet.btmeta")));
        assertTrue(adoptFrames.stream().anyMatch(f -> "progress".equals(f.get("type"))
                && f.get("data") instanceof Map<?, ?> d && "item_done".equals(d.get("event"))));

        // 6. seeding.stat_batch stats immutable + visible + .btmeta in one batch call
        var statFrames = invoke(worker, Map.of(
                "operation", "seeding.stat_batch",
                "root", root.toString(),
                "io_concurrency", 2,
                "expected_version", router.currentVersion(),
                "payload", Map.of(
                        "expected_root_id", "root-token-123",
                        "items", List.of(Map.of(
                                "id", localTorrent.identity(),
                                "immutable", ".state/history/" + localTorrent.identity() + "/20261224.parquet",
                                "visible", "data/cn/stock/base/1d/2026/12/20261224.parquet",
                                "metadata", ".state/history/" + localTorrent.identity() + "/20261224.parquet.btmeta")))));
        @SuppressWarnings("unchecked")
        var statObs = ((List<Map<String, Object>>) lastResult(statFrames).get("observations")).get(0);
        assertEquals(true, statObs.get("metadata"));
        assertEquals(2, ((List<?>) statObs.get("files")).size());

        // 7. publication.verify_batch validates BT pieces purely in Java
        var verifyFrames = invoke(worker, Map.of(
                "operation", "publication.verify_batch",
                "root", root.toString(),
                "io_concurrency", 2,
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

        // 8. storage.remove_batch observe/stage/finish round-trip (rollback restores original cleanly)
        var obsFrames = invoke(worker, Map.of(
                "operation", "storage.remove_batch",
                "root", root.toString(),
                "expected_version", router.currentVersion(),
                "payload", Map.of(
                        "expected_root_id", "root-token-123",
                        "action", "observe",
                        "paths", List.of("data/cn/stock/base/1d/2026/12/20261224.parquet"))));
        @SuppressWarnings("unchecked")
        var observedMap = (Map<String, Object>) lastResult(obsFrames).get("observed");
        Object fileStamp = observedMap.get("data/cn/stock/base/1d/2026/12/20261224.parquet");
        assertNotNull(fileStamp);

        String delId = "a".repeat(32);
        var stageFrames = invoke(worker, Map.of(
                "operation", "storage.remove_batch",
                "root", root.toString(),
                "expected_version", router.currentVersion(),
                "payload", Map.of(
                        "expected_root_id", "root-token-123",
                        "action", "stage",
                        "id", delId,
                        "files", List.of(Map.of(
                                "path", "data/cn/stock/base/1d/2026/12/20261224.parquet",
                                "stamp", fileStamp,
                                "index", 0)))));
        assertEquals(1, ((Number) lastResult(stageFrames).get("staged")).intValue());
        assertFalse(Files.exists(sample));

        // Rollback (committed=false) restores file atomically.
        var rollbackFrames = invoke(worker, Map.of(
                "operation", "storage.remove_batch",
                "root", root.toString(),
                "expected_version", router.currentVersion(),
                "payload", Map.of(
                        "expected_root_id", "root-token-123",
                        "action", "finish",
                        "id", delId,
                        "committed", false,
                        "files", List.of(Map.of(
                                "path", "data/cn/stock/base/1d/2026/12/20261224.parquet",
                                "stamp", fileStamp,
                                "index", 0)))));
        assertEquals(false, lastResult(rollbackFrames).get("pending"));
        assertTrue(Files.isRegularFile(sample));
        assertNotNull(SinglePassTorrentHash.parseAndValidateMeta(workerMeta, localTorrent.identity(), "20261224.parquet", (long) bytes.length));
    }

    private static Path createSyntheticFatJar(Path dest, List<String> snappyEntries, List<String> zstdEntries)
            throws Exception {
        byte[] snappyJar = buildTinyJar(snappyEntries);
        byte[] zstdJar = buildTinyJar(zstdEntries);
        try (var zos = new ZipOutputStream(Files.newOutputStream(dest))) {
            zos.putNextEntry(new ZipEntry("BOOT-INF/lib/snappy-java-1.1.10.7.jar"));
            zos.write(snappyJar);
            zos.closeEntry();
            zos.putNextEntry(new ZipEntry("BOOT-INF/lib/zstd-jni-1.5.7-3.jar"));
            zos.write(zstdJar);
            zos.closeEntry();
        }
        return dest;
    }

    private static byte[] buildTinyJar(List<String> entryNames) throws Exception {
        var baos = new ByteArrayOutputStream();
        try (var zos = new ZipOutputStream(baos)) {
            for (String name : entryNames) {
                zos.putNextEntry(new ZipEntry(name));
                zos.write(1);
                zos.closeEntry();
            }
        }
        return baos.toByteArray();
    }

    @Test
    void invalidExecutionConfigFailsClosedInsteadOfFallingBackToLocal(@TempDir Path root) throws Exception {
        var router = new ExecutionRouter(mapper);
        // Missing config defaults to local (first-install behavior).
        assertFalse(router.resolveConfig(root, null).isSsh());

        // Unknown execution_mode fails closed.
        var badMode = assertThrows(RemoteExecutionException.class,
                () -> ExecutionConfig.fromSettings(Map.of("execution_mode", "shh")));
        assertEquals("config_invalid", badMode.code());

        // Corrupt config.json fails closed instead of silently dumping IO onto SMB.
        Files.createDirectories(root.resolve(".state"));
        Files.writeString(root.resolve(".state/config.json"), "{broken json");
        router.invalidateConfig(root);
        var corrupt = assertThrows(RemoteExecutionException.class, () -> router.resolveConfig(root, null));
        assertEquals("config_invalid", corrupt.code());
    }

    @Test
    void sshWatchdogTerminatesBlockingProcessOnTimeout() throws Exception {
        Process process = new ProcessBuilder("sh", "-c", "sleep 10").start();
        var timedOut = new java.util.concurrent.atomic.AtomicBoolean(false);
        var future = SshExecutor.armTimeout(process, Duration.ofSeconds(1), timedOut);
        try {
            byte[] out = process.getInputStream().readAllBytes();
            assertEquals(0, out.length);
            assertTrue(process.waitFor(3, java.util.concurrent.TimeUnit.SECONDS));
            assertTrue(timedOut.get());
        } finally {
            future.cancel(false);
            if (process.isAlive()) process.destroyForcibly();
        }
    }

    @Test
    void downloadsCrossArchWorkerJarVerifiesSha256AndCachesIt(@TempDir Path dir) throws Exception {
        var router = new ExecutionRouter(mapper);
        String ver = router.currentVersion();
        Path sourceJar = createSyntheticFatJar(
                dir.resolve("release-src.jar"),
                List.of("org/xerial/snappy/native/Linux/x86_64/libsnappyjava.so"),
                List.of("linux/amd64/libzstd-jni.so"));
        byte[] jarBytes = Files.readAllBytes(sourceJar);
        String jarSha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(jarBytes));
        String fileName = "fqdb-core-" + ver + "-linux-x86_64.jar";
        var manifest = Map.of(
                "version", ver,
                "workers", Map.of(
                        "linux-x86_64", Map.of("filename", fileName, "sha256", jarSha, "size", jarBytes.length),
                        "linux-aarch64", Map.of("filename", "fqdb-core-" + ver + "-linux-aarch64.jar",
                                "sha256", "0".repeat(64), "size", jarBytes.length)));
        byte[] manifestBytes = mapper.writeValueAsBytes(manifest);

        var jarDownloads = new java.util.concurrent.atomic.AtomicInteger();
        var routes = Map.of(
                "/v" + ver + "/release.json", manifestBytes,
                "/v" + ver + "/" + fileName, jarBytes,
                "/v" + ver + "/fqdb-core-" + ver + "-linux-aarch64.jar", jarBytes);
        try (var server = new java.net.ServerSocket(0, 10, java.net.InetAddress.getLoopbackAddress())) {
            int port = server.getLocalPort();
            var running = new java.util.concurrent.atomic.AtomicBoolean(true);
            Thread t = new Thread(() -> {
                while (running.get()) {
                    try (var sock = server.accept()) {
                        var in = new BufferedReader(new java.io.InputStreamReader(sock.getInputStream(), StandardCharsets.UTF_8));
                        String reqLine = in.readLine();
                        if (reqLine == null) continue;
                        String path = reqLine.split(" ")[1];
                        while (true) {
                            String h = in.readLine();
                            if (h == null || h.isEmpty()) break;
                        }
                        byte[] body = routes.get(path);
                        var out = sock.getOutputStream();
                        if (body == null) {
                            out.write("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                    .getBytes(StandardCharsets.US_ASCII));
                        } else {
                            if (path.endsWith(".jar")) jarDownloads.incrementAndGet();
                            out.write(("HTTP/1.1 200 OK\r\nContent-Length: " + body.length
                                    + "\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                            out.write(body);
                        }
                        out.flush();
                    } catch (Exception ignored) {
                    }
                }
            }, "test-release-server");
            t.setDaemon(true);
            t.start();
            try {
                Path cacheDir = dir.resolve("cache");
                String base = "http://127.0.0.1:" + port;

                // 1. Fresh download verifies SHA-256 + native codecs and caches locally.
                Path downloaded = router.downloadWorkerJar("linux-x86_64", cacheDir, base);
                assertEquals(cacheDir.resolve(fileName), downloaded);
                assertArrayEquals(jarBytes, Files.readAllBytes(downloaded));
                assertEquals(1, jarDownloads.get());

                // 2. Subsequent resolveWorkerJar hits local cache without re-downloading.
                Path armOnlyJar = createSyntheticFatJar(
                        dir.resolve("arm-only.jar"),
                        List.of("org/xerial/snappy/native/Linux/aarch64/libsnappyjava.so"),
                        List.of("linux/aarch64/libzstd-jni.so"));
                assertEquals(downloaded, router.resolveWorkerJar(armOnlyJar, "linux-x86_64", cacheDir));

                // 3. Re-invoking downloadWorkerJar also reuses verified cached file.
                assertEquals(downloaded, router.downloadWorkerJar("linux-x86_64", cacheDir, base));
                assertEquals(1, jarDownloads.get());

                // 4. SHA-256 mismatch is strictly rejected and leaves no corrupt cached JAR behind.
                var badSha = assertThrows(RemoteExecutionException.class,
                        () -> router.downloadWorkerJar("linux-aarch64", cacheDir, base));
                assertEquals("worker_download_failed", badSha.code());
                assertFalse(Files.exists(cacheDir.resolve("fqdb-core-" + ver + "-linux-aarch64.jar")));
            } finally {
                running.set(false);
            }
        }
    }

    @Test
    void sameMtimeHandlesSmb100NsQuantization() {
        long ext4 = 1_796_806_641_978_427_419L;
        long smb3 = 1_796_806_641_978_427_400L;
        assertTrue(org.freequantdb.infrastructure.filesystem.LocalFileEvidence.sameMtime(ext4, ext4));
        assertTrue(org.freequantdb.infrastructure.filesystem.LocalFileEvidence.sameMtime(ext4, smb3));
        assertTrue(org.freequantdb.infrastructure.filesystem.LocalFileEvidence.sameMtime(smb3, ext4));
        assertTrue(org.freequantdb.infrastructure.filesystem.LocalFileEvidence.sameMtime(ext4 + 80L, ext4));
        assertFalse(org.freequantdb.infrastructure.filesystem.LocalFileEvidence.sameMtime(ext4, ext4 + 100L));
        assertFalse(org.freequantdb.infrastructure.filesystem.LocalFileEvidence.sameMtime(ext4, ext4 + 1_000_000L));
        assertFalse(org.freequantdb.infrastructure.filesystem.LocalFileEvidence.sameMtime(Long.MIN_VALUE, smb3));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> invoke(DataLocalWorker worker, Map<String, Object> req) throws Exception {
        String line = mapper.writeValueAsString(req) + "\n";
        var baos = new ByteArrayOutputStream();
        try (var out = new PrintStream(baos, true, StandardCharsets.UTF_8);
             var in = new BufferedReader(new StringReader(line))) {
            worker.run(new String[]{"worker", "run"}, in, out);
        }
        var frames = new ArrayList<Map<String, Object>>();
        for (String l : baos.toString(StandardCharsets.UTF_8).lines().toList()) {
            if (l.isBlank()) continue;
            frames.add((Map<String, Object>) mapper.readValue(l, Map.class));
        }
        return frames;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> lastResult(List<Map<String, Object>> frames) {
        var last = frames.get(frames.size() - 1);
        assertEquals("result", last.get("type"), () -> "Unexpected frame: " + last);
        return (Map<String, Object>) last.get("data");
    }
}
