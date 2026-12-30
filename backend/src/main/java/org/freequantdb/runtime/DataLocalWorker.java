package org.freequantdb.runtime;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.infrastructure.sqlite.MountedStorage;
import org.freequantdb.modules.catalog.service.CatalogMirrorSync;
import org.freequantdb.modules.catalog.service.CatalogTransactions;
import org.freequantdb.modules.publication.service.PublicationVerifier;
import org.freequantdb.modules.query.service.DescriptorReadService;
import org.freequantdb.modules.seeding.service.SeedInventory;
import org.freequantdb.modules.storage.service.LocalArchiveAggregator;
import org.freequantdb.modules.storage.service.LocalCatalogScan;
import org.freequantdb.modules.storage.service.LocalPackageAdoption;
import org.freequantdb.modules.storage.service.LocalRemovalFiles;
import org.freequantdb.modules.validation.service.CatalogPackageHash;
import org.freequantdb.modules.validation.service.FileIntegrityValidator;
import org.freequantdb.modules.validation.service.PackageInspection;
import org.springframework.stereotype.Service;

/**
 * Lightweight data-side worker entrypoint invoked via {@code java -jar fqdb-core.jar worker run}.
 *
 * <p>Never starts Tomcat, BT seeding sessions, schedulers, or writes SQLite. Every operation
 * delegates directly to the exact same data-side handler method used in local mode so local and
 * SSH modes share 100% identical business logic and only differ in execution location.
 */
@Service
public final class DataLocalWorker {
    private static final TypeReference<Map<String, Object>> OBJECT = new TypeReference<>() {};
    private final ObjectMapper mapper;
    private final ExecutionRouter router;
    private final LocalCatalogScan catalogScan;
    private final LocalPackageAdoption packageAdoption;
    private final LocalArchiveAggregator archiveAggregator;
    private final LocalRemovalFiles removalFiles;
    private final SeedInventory seedInventory;
    private final CatalogPackageHash packageHash;
    private final PublicationVerifier publicationVerifier;
    private final FileIntegrityValidator integrityValidator;
    private final PackageInspection packageInspection;
    private final DescriptorReadService descriptorRead;
    private final CatalogMirrorSync catalogMirrorSync;
    private final CatalogTransactions catalogTransactions;

    public DataLocalWorker(
            ObjectMapper mapper,
            ExecutionRouter router,
            LocalCatalogScan catalogScan,
            LocalPackageAdoption packageAdoption,
            LocalArchiveAggregator archiveAggregator,
            LocalRemovalFiles removalFiles,
            SeedInventory seedInventory,
            CatalogPackageHash packageHash,
            PublicationVerifier publicationVerifier,
            FileIntegrityValidator integrityValidator,
            PackageInspection packageInspection,
            DescriptorReadService descriptorRead,
            CatalogMirrorSync catalogMirrorSync,
            CatalogTransactions catalogTransactions) {
        this.mapper = mapper;
        this.router = router;
        this.catalogScan = catalogScan;
        this.packageAdoption = packageAdoption;
        this.archiveAggregator = archiveAggregator;
        this.removalFiles = removalFiles;
        this.seedInventory = seedInventory;
        this.packageHash = packageHash;
        this.publicationVerifier = publicationVerifier;
        this.integrityValidator = integrityValidator;
        this.packageInspection = packageInspection;
        this.descriptorRead = descriptorRead;
        this.catalogMirrorSync = catalogMirrorSync;
        this.catalogTransactions = catalogTransactions;
    }

    public void run(String[] args, BufferedReader input, PrintStream output) throws IOException {
        String sub = args.length >= 2 ? args[1] : "run";
        if (!"run".equals(sub) && !"probe".equals(sub)) {
            emit(output, errorFrame("invalid_args", "Usage: fqdb worker [run|probe]"));
            return;
        }
        String line = input.readLine();
        if (line == null || line.isBlank()) {
            emit(output, errorFrame("empty_request", "Missing worker JSON request on stdin"));
            return;
        }
        Map<String, Object> req;
        try {
            req = mapper.readValue(line, OBJECT);
        } catch (IOException malformed) {
            emit(output, errorFrame("invalid_json", "Malformed worker JSON request: " + malformed.getMessage()));
            return;
        }
        String operation = req.get("operation") instanceof String s ? s : "";
        String rootStr = req.get("root") instanceof String s ? s : "";
        String expectedVersion = req.get("expected_version") instanceof String s ? s : null;
        int ioConcurrency = req.get("io_concurrency") instanceof Number n ? Math.max(1, Math.min(8, n.intValue())) : 1;
        @SuppressWarnings("unchecked")
        Map<String, Object> payload = req.get("payload") instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();

        try {
            String workerVersion = router.currentVersion();
            if (!"probe".equals(operation) && expectedVersion != null && !expectedVersion.isBlank()
                    && !expectedVersion.equals(workerVersion)) {
                emit(output, errorFrame("version_mismatch",
                        "Worker 版本不一致（远程 v" + workerVersion + "，本地 v" + expectedVersion + "），请先更新 Worker。"));
                return;
            }
            if (rootStr.isBlank()) {
                emit(output, errorFrame("config_missing", "Missing remote data root"));
                return;
            }
            Path root = Path.of(rootStr).toAbsolutePath().normalize();
            if (!Files.isDirectory(root)) {
                emit(output, errorFrame("root_missing", "远程数据目录不存在：" + root));
                return;
            }
            root = root.toRealPath();
            if (!"probe".equals(operation)) {
                verifyRootId(root, payload.get("expected_root_id") instanceof String s ? s.strip() : "");
            }

            Consumer<Map<String, Object>> progressSink = data -> {
                if (data != null) emit(output, Map.of("type", "progress", "data", data));
            };

            Map<String, Object> result = switch (operation) {
                case "probe" -> handleProbe(root, payload, workerVersion);
                case "catalog.scan" -> catalogScan.executeDataSideScan(root, payload, ioConcurrency, progressSink);
                case "catalog.prepare_sync" -> catalogMirrorSync.executeDataSidePrepare(root, payload, ioConcurrency, progressSink);
                case "catalog.apply_batch" -> catalogTransactions.executeDataSideApply(root, payload, ioConcurrency, progressSink);
                case "package.adopt_batch" -> packageAdoption.executeDataSideAdopt(root, payload, ioConcurrency, progressSink);
                case "storage.aggregate_batch" -> archiveAggregator.executeDataSideAggregate(root, payload, ioConcurrency, progressSink);
                case "storage.concatenate" -> archiveAggregator.executeDataSideConcatenate(root, payload, ioConcurrency, progressSink);
                case "storage.remove_batch" -> removalFiles.executeDataSideRemoval(root, payload, ioConcurrency, progressSink);
                case "seeding.stat_batch" -> seedInventory.executeDataSideStat(root, payload, ioConcurrency, progressSink);
                case "package.verify_hashes" -> packageHash.executeDataSideVerify(root, payload, ioConcurrency, progressSink);
                case "publication.verify_batch" -> publicationVerifier.executeDataSideVerify(root, payload, ioConcurrency, progressSink);
                case "torrent.create_batch" -> integrityValidator.executeDataSideCreateTorrents(root, payload, ioConcurrency, progressSink);
                case "file.digest_batch" -> integrityValidator.executeDataSideDigestBatch(root, payload, ioConcurrency, progressSink);
                case "quality.inspect_batch" -> packageInspection.executeDataSideQualityBatch(root, payload, ioConcurrency, progressSink);
                case "query.instruments_batch" -> descriptorRead.executeDataSideInstruments(root, payload, ioConcurrency, progressSink);
                default -> throw new IllegalArgumentException("Unsupported worker operation: " + operation);
            };
            emit(output, Map.of("type", "result", "data", result));
        } catch (IllegalArgumentException bad) {
            emit(output, errorFrame("bad_request", Objects.toString(bad.getMessage(), "Invalid worker request")));
        } catch (Exception error) {
            emit(output, errorFrame("worker_error", Objects.toString(error.getMessage(), error.getClass().getSimpleName())));
        }
    }

    private Map<String, Object> handleProbe(Path root, Map<String, Object> payload, String workerVersion) {
        String localId = payload.get("expected_root_id") instanceof String s ? s.strip() : "";
        String remoteId = ExecutionRouter.readRootId(root);
        var out = new LinkedHashMap<String, Object>();
        out.put("worker_version", workerVersion);
        out.put("protocol_version", org.freequantdb.common.BuildMetadata.protocolVersion());
        out.put("java_version", System.getProperty("java.version"));
        out.put("os", System.getProperty("os.name"));
        out.put("arch", System.getProperty("os.arch"));
        out.put("platform", ExecutionRouter.localPlatform());
        out.put("root", root.toString());
        out.put("root_id", remoteId);
        out.put("root_id_matches", !localId.isEmpty() && localId.equals(remoteId));
        out.put("mount", MountedStorage.inspect(root).toMap());
        out.put("has_catalog", Files.isDirectory(root.resolve("catalog")));
        out.put("has_data", Files.isDirectory(root.resolve("data")));
        String codecError = probeNativeCodecs();
        out.put("codecs_ok", codecError == null);
        if (codecError != null) out.put("codecs_error", codecError);
        return out;
    }

    private static String probeNativeCodecs() {
        try {
            byte[] sample = "fqdb-worker-codec-probe".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            byte[] snappy = org.xerial.snappy.Snappy.compress(sample);
            if (!java.util.Arrays.equals(sample, org.xerial.snappy.Snappy.uncompress(snappy))) {
                return "snappy round-trip failed";
            }
            byte[] zstd = com.github.luben.zstd.Zstd.compress(sample);
            if (!java.util.Arrays.equals(sample, com.github.luben.zstd.Zstd.decompress(zstd, sample.length))) {
                return "zstd round-trip failed";
            }
            return null;
        } catch (Throwable error) {
            return error.getClass().getSimpleName() + ": " + Objects.toString(error.getMessage(), "");
        }
    }

    private static void verifyRootId(Path root, String expectedRootId) {
        if (expectedRootId == null || expectedRootId.isBlank()) return;
        String actual = ExecutionRouter.readRootId(root);
        if (!expectedRootId.equals(actual)) {
            throw new IllegalArgumentException(
                    "远程数据根身份不一致（期望 " + expectedRootId + "，实际 " + actual + "）。请检查 remote_root 配置。");
        }
    }

    private static Map<String, Object> errorFrame(String code, String message) {
        return Map.of("type", "error", "code", code, "message", message);
    }

    private void emit(PrintStream output, Map<String, Object> frame) {
        try {
            byte[] bytes = mapper.writeValueAsBytes(frame);
            synchronized (output) {
                output.write(bytes);
                output.write('\n');
                output.flush();
            }
        } catch (IOException error) {
            throw new IllegalStateException("Failed to write worker frame", error);
        }
    }
}
