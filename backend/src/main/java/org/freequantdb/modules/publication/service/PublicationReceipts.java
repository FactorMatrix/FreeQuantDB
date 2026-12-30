package org.freequantdb.modules.publication.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.modules.catalog.service.PublicationPolicy;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.modules.storage.service.SnapshotFiles;
import org.freequantdb.infrastructure.metainfo.SinglePassTorrentHash;
import org.freequantdb.infrastructure.metainfo.TorrentValidation;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.service.CatalogEdits;
import org.freequantdb.modules.catalog.service.CatalogTransactions;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.validation.service.ParquetEvidenceService;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.*;
import java.util.*;

import static org.freequantdb.modules.catalog.service.CatalogPresentation.object;

/** Compute receipts and publish a verified immutable package while the caller holds the catalog lock. */
@Service
public class PublicationReceipts {
    private final ObjectMapper json;
    private final LocalCatalogFiles files;
    private final PublicationMirror mirror;
    private final PublicationPolicy policy;
    private final CatalogTransactions transactions;
    private final CatalogEdits edits;
    private final AsyncOperations jobs;

    public PublicationReceipts(ObjectMapper json, LocalCatalogFiles files, PublicationMirror mirror,
                               PublicationPolicy policy, CatalogEdits edits, AsyncOperations jobs, CatalogTransactions transactions) {
        this.transactions = transactions;
        this.json = json;
        this.files = files;
        this.mirror = mirror;
        this.policy = policy;
        this.edits = edits;
        this.jobs = jobs;
    }

    @SdkOperation("publication.write_receipts")
    public CompletableFuture<Map<String,Object>> writeReceipts(Map<String,Object> args) {
        return jobs.submit(() -> {
            try {
                Path root = Path.of((String) args.get("root")).toRealPath();
                try (var ignored = transactions.lock(root)) { write(root, args); }
                return Map.of("done", true);
            } catch (IOException e) { throw new UncheckedIOException(e.getMessage(), e); }
        });
    }

    static void install(Path root, Map<String,Object> entry, Path source, byte[] metadata) throws IOException {
        String id = (String)entry.get("info_hash");
        String name = SnapshotFiles.immutable(root, entry).getFileName().toString();
        Long expectedSize = entry.get("size") instanceof Number n ? n.longValue() : null;
        TorrentValidation.checkedMetadata(metadata, id, name, expectedSize, false);
        var checked = SinglePassTorrentHash.verifyAgainstMeta(source, metadata, id, name, expectedSize, false);
        if (!checked.piecesValid())
            throw new IllegalArgumentException("Market file failed native torrent piece verification");
        SnapshotFiles.stage(root, entry, source);
        Path target = SnapshotFiles.metadata(root, entry);
        try {
            if (Files.notExists(target, LinkOption.NOFOLLOW_LINKS)) {
                FileOperations.writeAtomic(target, metadata, true);
                return;
            }
        } catch (FileAlreadyExistsException raced) { /* A concurrent verified download may install this identity. */ }
        TorrentValidation.checkCached(target, id, name, entry.get("size"));
    }

    void write(Path root, Map<String,Object> args) throws IOException {
        var e = object(args, "entry");
        String scope = CatalogManifest.requireScope(e);
        String period = (String)e.get("period");
        boolean sealed = Boolean.TRUE.equals(args.get("sealed"));
        Path content = SnapshotFiles.immutable(root, e);
        var recipe = mirror.receipt(root, content, "rollup");
        if (!recipe.isEmpty()) CatalogManifest.rollup(period, recipe.get("rollup"));
        if (args.get("rollup") != null) {
            CatalogManifest.rollup(period, args.get("rollup"));
            recipe = Map.of("rollup", args.get("rollup"), "sealed", sealed || Boolean.TRUE.equals(recipe.get("sealed")));
            FileOperations.writeAtomic(content.resolveSibling("rollup.json"), json.writeValueAsBytes(recipe), false);
        }
        Map<String,Object> index;
        try { index = files.rawIndex(root, LocalCatalogFiles.indexPath(scope)); }
        catch (NoSuchFileException missing) { index = Map.of(); }
        var days = PublicationPolicy.<String>list(e, "trading_days");
        policy.publicationCheck(Map.of("days", days, "index", index));
        Object counts;
        if ("day".equals(e.get("period_kind"))) counts = Map.of(e.get("start_date"), e.get("rows"));
        else {
            var prior = mirror.receipt(root, content, "daily_rows");
            var oldCounts = object(prior, "daily_rows");
            Object measured = args.get("counts");
            if (measured == null)
                measured = oldCounts.isEmpty() ? ParquetEvidenceService.rowsByDay(content, object(e,"day_groups")) : oldCounts;
            var zeros = oldCounts.entrySet().stream().filter(day -> day.getValue() instanceof Number n && n.longValue() == 0)
                    .map(Map.Entry::getKey).toList();
            var span = CatalogManifest.bounds(period);
            var facts = new HashMap<>(args);
            facts.put("index", index);
            facts.put("requested", sealed);
            facts.put("previous", Boolean.TRUE.equals(e.get("complete")) || Boolean.TRUE.equals(recipe.get("sealed"))
                    || Boolean.TRUE.equals(prior.get("sealed")));
            facts.put("days", days);
            facts.put("counts", measured);
            facts.put("first", span.start().toString());
            facts.put("last", span.end().toString());
            facts.put("end", e.get("end_date"));
            facts.put("approved_empty", zeros);
            var result = CatalogManifest.map(policy.publicationReceipt(facts));
            if (!prior.equals(result))
                FileOperations.writeAtomic(content.resolveSibling("daily_rows.json"), json.writeValueAsBytes(result), false);
            counts = result.get("daily_rows");
        }
        var document = mirror.document(e);
        document.put("daily_rows", counts);
        if (!recipe.isEmpty()) document.put("rollup", recipe.get("rollup"));
        var keys = (List<?>)args.get("keys");
        var dataset = new LinkedHashMap<String, Object>();
        dataset.put("schema_version", 6);
        dataset.put("fields", args.get("fields"));
        if (keys != null && !keys.isEmpty() && keys.get(0) instanceof String ic && !ic.isBlank()) {
            dataset.put("instrument_column", ic);
        }
        if (keys != null && keys.size() > 1 && keys.get(1) instanceof String tc && !tc.isBlank()) {
            dataset.put("time_column", tc);
        }
        edits.writePublication(root, scope, period, dataset, document);
    }
}
