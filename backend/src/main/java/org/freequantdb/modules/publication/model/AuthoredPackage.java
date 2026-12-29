package org.freequantdb.modules.publication.model;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.modules.storage.service.SnapshotFiles;
import org.freequantdb.infrastructure.metainfo.TorrentJobs;
import org.freequantdb.infrastructure.metainfo.TorrentValidation;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.ArchiveRowIndex;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.service.CatalogEdits;
import org.freequantdb.modules.catalog.service.CatalogPresentation;
import org.freequantdb.modules.catalog.service.CatalogTransactions;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.download.model.MagnetEntries;
import org.freequantdb.modules.publication.service.PublicationMirror;
import org.freequantdb.modules.catalog.service.PublicationPolicy;
import org.freequantdb.modules.market.service.MarketDefinitions;
import org.freequantdb.modules.validation.service.ParquetEvidenceService;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.api.InventoryReadApi;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.*;
import java.util.*;

/** Prepare a standardized Parquet outside the catalog lock and commit the same verified identity under it. */
@Service
public class AuthoredPackage {
    private final LocalCatalogFiles catalog;
    private final CatalogTransactions transactions;
    private final CatalogEdits edits;
    private final MarketDefinitions market;
    private final PublicationMirror mirrors;
    private final PublicationPolicy policy;
    private final ParquetEvidenceService parquet;
    private final TorrentValidation torrents;
    private final SnapshotFiles snapshots;
    private final InventoryReadApi inventory;
    private final ObjectMapper json;
    private final AsyncOperations jobs;

    public AuthoredPackage(LocalCatalogFiles catalog, CatalogEdits edits, MarketDefinitions market, PublicationMirror mirrors,
                          PublicationPolicy policy, ParquetEvidenceService parquet, TorrentValidation torrents,
                          SnapshotFiles snapshots, InventoryReadApi inventory, ObjectMapper json, AsyncOperations jobs, CatalogTransactions transactions) {
        this.transactions = transactions;
        this.catalog = catalog;
        this.edits = edits;
        this.market = market;
        this.mirrors = mirrors;
        this.policy = policy;
        this.parquet = parquet;
        this.torrents = torrents;
        this.snapshots = snapshots;
        this.inventory = inventory;
        this.json = json;
        this.jobs = jobs;
    }

    @SdkOperation("publication.describe")
    public CompletableFuture<Map<String,Object>> publicationDescribe(Map<String,Object> args) {
        return jobs.submit(() -> {
            try {
                Path root = Path.of((String)args.get("root")).toRealPath();
                if (!(args.get("path") instanceof String descriptor) || !descriptor.endsWith(".parquet.json"))
                    throw new IllegalArgumentException("Supply the canonical catalog-relative Parquet descriptor path");
                String scope = LocalCatalogFiles.scopeOf(descriptor);
                String period = descriptor.substring(descriptor.lastIndexOf('/') + 1, descriptor.length() - ".parquet.json".length());
                if (!descriptor.equals(CatalogManifest.filePath(scope, period) + ".json"))
                    throw new IllegalArgumentException("Supply the canonical catalog-relative Parquet descriptor path");
                Path staging = LocalFileEvidence.checked(root,".state/staging");
                Files.createDirectories(staging);
                Path work = Files.createTempDirectory(staging,"describe-package-");
                Path content = work.resolve(period + ".parquet");
                try {
                    String indexPath = LocalCatalogFiles.indexPath(scope);
                    var index = catalog.rawIndex(root,indexPath);
                    var prepared = prepare(root,content,descriptor,period,index,args);
                    try (var ignored = transactions.lock(root)) {
                        if (!index.equals(catalog.rawIndex(root,indexPath)))
                            throw new IllegalArgumentException("Dataset index changed while preparing its descriptor");
                        return Map.of("value",commit(root,content,descriptor,scope,period,prepared));
                    }
                } finally {
                    Files.deleteIfExists(work.resolve("verified.btmeta"));
                    Files.deleteIfExists(content);
                    Files.delete(work);
                }
            } catch (IOException error) { throw new UncheckedIOException(error.getMessage(), error); }
        });
    }

    private record Prepared(Map<String,Object> entry, Map<String,Object> descriptor, List<Number> stamp) {}

    private Prepared prepare(Path root, Path content, String descriptor, String period, Map<String,Object> index,
                         Map<String,Object> args) throws IOException {
        Path source = Path.of((String)args.get("source"));
        if (!Files.isRegularFile(source)) throw new IllegalArgumentException("Supply an existing standardized input Parquet file");
        Files.copy(source, content);
        boolean dailyRowsOrder = ArchiveRowIndex.ROW_DATE_ORDER_DAILY_ROWS.equals(args.get(ArchiveRowIndex.ROW_DATE_ORDER_KEY));
        if (args.containsKey(ArchiveRowIndex.ROW_DATE_ORDER_KEY) && args.get(ArchiveRowIndex.ROW_DATE_ORDER_KEY) != null && !dailyRowsOrder) {
            throw new IllegalArgumentException("Unsupported row_date_order: " + args.get(ArchiveRowIndex.ROW_DATE_ORDER_KEY));
        }
        Map<String, Object> suppliedDaily = null;
        Map<String, Object> rowOrderDesc = null;
        var approvedEmpty = new LinkedHashSet<String>();
        var range = CatalogManifest.bounds(period);
        if (dailyRowsOrder) {
            Object rawDaily = args.get("daily_rows");
            if (rawDaily instanceof Map<?, ?> map && !map.isEmpty()) {
                suppliedDaily = new LinkedHashMap<>();
                for (var row : map.entrySet()) {
                    String day = String.valueOf(row.getKey());
                    suppliedDaily.put(day, row.getValue());
                    if (row.getValue() instanceof Number n && n.longValue() == 0) {
                        approvedEmpty.add(day);
                    }
                }
            } else if (period.length() == 8) {
                long totalRows;
                try (var reader = org.freequantdb.infrastructure.parquet.ParquetAccess.open(content)) {
                    totalRows = reader.getRecordCount();
                }
                suppliedDaily = Map.of(range.start().toString(), totalRows);
            } else {
                throw new IllegalArgumentException("row_date_order='daily_rows' requires daily_rows for multi-day packages");
            }
            rowOrderDesc = Map.of(ArchiveRowIndex.ROW_DATE_ORDER_KEY, ArchiveRowIndex.ROW_DATE_ORDER_DAILY_ROWS, "daily_rows", suppliedDaily);
        }
        String timeColumn = index.get("time_column") instanceof String tc && !tc.isBlank() ? tc : null;
        if (!dailyRowsOrder && timeColumn == null) {
            long totalRows;
            try (var reader = org.freequantdb.infrastructure.parquet.ParquetAccess.open(content)) {
                totalRows = reader.getRecordCount();
            }
            rowOrderDesc = Map.of("daily_rows", Map.of(range.start().toString(), totalRows));
        }
        var stats = parquet.statistics(content, PublicationPolicy.list(index,"fields"), (String)index.get("instrument_column"),
                timeColumn, market.usesMinuteIndex(index), rowOrderDesc);
        var torrent = TorrentJobs.create(content, 256 * 1024, (String)args.get("creator"));
        String magnet = (String)torrents.torrentMakeMagnet(Map.of("identity", torrent.identity(),
                "name", content.getFileName().toString(), "trackers", List.of()));
        String scope = LocalCatalogFiles.scopeOf(descriptor);
        var entry = MagnetEntries.forScope(scope, period, magnet);
        long size = Files.size(content);
        entry.put("size", size);
        var receipt = mirrors.receipt(root, SnapshotFiles.immutable(root, entry), "authored");
        var previous = CatalogPresentation.object(CatalogPresentation.object(receipt,"package"),"daily_rows");
        previous.entrySet().stream().filter(e -> e.getValue() instanceof Number n && n.longValue() == 0)
                .map(Map.Entry::getKey).forEach(approvedEmpty::add);
        var empty = new ArrayList<>(approvedEmpty);
        var published = new LinkedHashMap<>(CatalogPresentation.object(stats,"statistics"));
        published.put("start_date", range.start().toString());
        published.put("end_date", range.end().toString());
        published.put("daily_rows", policy.publicationCounts(Map.of("counts", stats.get("counts"), "index", index,
                "first", entry.get("start_date"), "last", entry.get("end_date"), "approved_empty", empty)));
        if (dailyRowsOrder) published.put(ArchiveRowIndex.ROW_DATE_ORDER_KEY, ArchiveRowIndex.ROW_DATE_ORDER_DAILY_ROWS);
        published.put("size_bytes", size);
        published.put("sha256", HexFormat.of().formatHex(FileOperations.digest(content)));
        published.put("magnet", magnet);
        CatalogManifest.parsePackage(Map.of("path", descriptor, "payload", published, "strict", true, "required", true));
        TorrentValidation.checkedMetadata(torrent.bytes(), torrent.identity(), content.getFileName().toString(), size, false);
        if (!TorrentJobs.verify(content, torrent.bytes())) throw new IllegalArgumentException("Authored package failed native torrent piece verification");
        Files.write(content.resolveSibling("verified.btmeta"), torrent.bytes(), StandardOpenOption.CREATE_NEW);
        return new Prepared(entry,published,LocalFileEvidence.stamp(content));
    }

    private Map<String,Object> commit(Path root, Path content, String descriptor, String scope, String period,
                                      Prepared evidence) throws IOException {
        var entry = evidence.entry();
        var published = evidence.descriptor();
        if (!evidence.stamp().equals(LocalFileEvidence.stamp(content)))
            throw new IllegalArgumentException("Parquet changed while preparing its descriptor");
        String id = (String)entry.get("info_hash");
        long size = ((Number)entry.get("size")).longValue();
        var key = org.freequantdb.modules.storage.api.InventoryWriteApi.key(entry);
        var selection = Map.<String,Object>of("path", LocalFileEvidence.checked(root,".state/state/index.sqlite3").toString(), "key", key);
        if (Files.exists(LocalFileEvidence.checked(root,(String)entry.get("file"))) && inventory.inventoryActiveHash(selection) == null)
            throw new IllegalArgumentException("The canonical destination already contains an unregistered file");
        Path metadata = SnapshotFiles.metadata(root,entry);
        try {
            if (Files.notExists(metadata)) FileOperations.installImmutable(content.resolveSibling("verified.btmeta"), metadata, true);
        } catch (FileAlreadyExistsException concurrent) { /* Validate the concurrently installed metadata below. */ }
        TorrentValidation.checkCached(metadata, id, content.getFileName().toString(), size);
        snapshots.acceptDownload(root, entry, content, size);
        if (!id.equals(inventory.inventoryActiveHash(selection)))
            throw new IllegalArgumentException("A newer local package revision is already active");
        edits.writePackage(root, scope, period, published);
        FileOperations.writeAtomic(metadata.resolveSibling("authored.json"), json.writeValueAsBytes(Map.of("package",published)), false);
        return Map.of("path",descriptor,"info_hash",id,"entry",entry,"package",published,"external_publication",false);
    }
}
