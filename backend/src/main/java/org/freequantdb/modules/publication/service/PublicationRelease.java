package org.freequantdb.modules.publication.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.modules.catalog.service.PublicationPolicy;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.sqlite.RootFileLock;
import org.freequantdb.modules.storage.service.SnapshotFiles;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.infrastructure.metainfo.SinglePassTorrentHash;
import org.freequantdb.infrastructure.metainfo.TorrentValidation;
import org.freequantdb.modules.validation.service.FileIntegrityValidator;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.storage.model.EntryContract;
import org.freequantdb.modules.catalog.service.CatalogTransactions;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.market.service.MarketDefinitions;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.api.InventoryReadApi;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.*;
import java.util.*;

import static org.freequantdb.modules.catalog.service.CatalogPresentation.object;

/** Resolve immutable revisions, validate coverage, stage original bytes, and atomically activate a release. */
@Service
public class PublicationRelease {
    private final LocalCatalogFiles files;
    private final CatalogTransactions catalog;
    private final PublicationReceipts receipts;
    private final PublicationSources sources;
    private final PublicationPolicy policy;
    private final InventoryReadApi inventory;
    private final DatasetRegistryApi registry;
    private final MarketDefinitions market;
    private final TorrentValidation torrents;
    private final SnapshotFiles snapshots;
    private final AsyncOperations jobs;
    private final ExecutionRouter router;
    private final FileIntegrityValidator validator;

    public PublicationRelease(LocalCatalogFiles files, CatalogTransactions catalog, PublicationReceipts receipts,
                              PublicationSources sources, PublicationPolicy policy, InventoryReadApi inventory,
                              MarketDefinitions market, TorrentValidation torrents, SnapshotFiles snapshots,
                              DatasetRegistryApi registry, AsyncOperations jobs,
                              ExecutionRouter router, FileIntegrityValidator validator) {
        this.files = files;
        this.catalog = catalog;
        this.receipts = receipts;
        this.sources = sources;
        this.policy = policy;
        this.inventory = inventory;
        this.registry = registry;
        this.market = market;
        this.torrents = torrents;
        this.snapshots = snapshots;
        this.jobs = jobs;
        this.router = router;
        this.validator = validator;
    }

    @SdkOperation("publication.import_native")
    public CompletableFuture<Map<String,Object>> publicationImportNative(Map<String,Object> args) {
        return jobs.submit(() -> {
            try {
                Path root = Path.of((String)args.get("root")).toRealPath();
                return importNative(root,args);
            } catch (IOException error) { throw new UncheckedIOException(error.getMessage(),error); }
        });
    }

    Map<String,Object> finish(Path root, Map<String,Object> args) throws IOException {
        var entry = object(args, "entry");
        String action = (String)args.get("action");
        if (action.equals("retain")) return Map.of("value",entry);
        try (var ignored = catalog.lock(root)) {
            if (action.equals("publish")) {
                receipts.write(root,args);
                return Map.of("value",entry);
            }
            if (!action.equals("register") && !action.equals("activate")) throw new IllegalArgumentException("Invalid publication action");
            var result = snapshots.commitPublication(root,entry,action.equals("register"), published -> {
                var receipt = new HashMap<>(args);
                receipt.put("entry",published);
                receipts.write(root,receipt);
            });
            return Map.of("value",result);
        }
    }

    private void validateEntry(Map<String, Object> entry, String database) {
        String scope = CatalogManifest.requireScope(entry);
        boolean supported = Integer.valueOf(2).equals(entry.get("schema_version"))
                || market.supportsScope(scope)
                || registry.hasScope(database, scope);
        EntryContract.validate(entry, supported);
    }

    private Map<String,Object> importNative(Path root, Map<String,Object> args) throws IOException {
        var guard = WorkerRoot.forNativeSession(root);
        var entry = new LinkedHashMap<>(object(args,"entry"));
        String database = LocalFileEvidence.checked(root,".state/state/index.sqlite3").toString();
        String scope = CatalogManifest.requireScope(entry);
        validateEntry(entry, database);
        Path source = Path.of((String)args.get("source"));
        String name = SnapshotFiles.immutable(root,entry).getFileName().toString();
        if (Integer.valueOf(2).equals(entry.get("schema_version")) || !Files.isRegularFile(source,LinkOption.NOFOLLOW_LINKS)
                || !name.equals(source.getFileName().toString()))
            throw new IllegalArgumentException("Migration needs a rich publication and its original single Parquet file");
        byte[] metadata = TorrentValidation.decodeMetadata((String)args.get("metadata"));
        var info = TorrentValidation.checkedMetadata(metadata,(String)entry.get("info_hash"),name,entry.get("size"),true);
        entry.put("magnet",torrents.torrentMakeMagnet(Map.of("identity",entry.get("info_hash"),"name",name,"trackers",info.get("trackers"))));
        entry.put("torrent","");
        var schema = CatalogManifest.map(registry.registryDataset(Map.of("path",database,"id",scope)));
        if (schema == null || schema.isEmpty()) throw new IllegalArgumentException("Unregistered dataset scope: " + scope);
        var fields = CatalogManifest.map(schema.get("fields"));
        var keys = new ArrayList<Object>(2);
        keys.add(schema.get("instrument_column"));
        keys.add(schema.get("time_column"));
        var request = new LinkedHashMap<String,Object>();
        request.put("action","register"); request.put("entry",entry);
        request.put("fields",List.copyOf(fields.keySet()));
        request.put("keys",keys);
        request.put("timezone",schema.get("timezone"));
        request.put("calendar",schema.get("calendar") instanceof List<?> cal ? cal : List.of());

        Path staging = LocalFileEvidence.checked(root,".state/staging");
        Files.createDirectories(staging);
        Path temporary = Files.createTempDirectory(staging,"native-import-");
        Path local = temporary.resolve(name);
        try {
            // External originals must remain independent of the immutable snapshot installed by hard link.
            try (var input = Files.newInputStream(source,StandardOpenOption.READ,LinkOption.NOFOLLOW_LINKS)) {
                Files.copy(input,local);
            }
            guard.checked();
            try (var ignored = RootFileLock.acquire(LocalFileEvidence.checked(root,".state/state/publication.lock"))) {
                PublicationReceipts.install(root,entry,local,metadata);
                return finish(guard.checked(),request);
            }
        } finally {
            if (guard.available()) {
                Files.deleteIfExists(local);
                Files.deleteIfExists(temporary);
            }
        }
    }

    Map<String,Object> prepare(Path root, Map<String,Object> args) throws IOException {
        var facts = new HashMap<>(args);
        String scope = CatalogManifest.requireScope(args), period = (String)args.get("period"), kind = (String)args.get("kind");
        String file = "data/" + CatalogManifest.filePath(scope, period);
        var days = object(args,"groups").keySet().stream().sorted().toList();
        Path db = LocalFileEvidence.checked(root,".state/state/index.sqlite3");
        Path source = Path.of((String)args.get("path")).toRealPath();
        if (!source.startsWith(LocalFileEvidence.checked(root,".state/staging"))
                || !source.getFileName().toString().equals(period + ".parquet"))
            throw new IllegalArgumentException("Invalid publication staging path");
        try { facts.put("index",files.rawIndex(root,LocalCatalogFiles.indexPath(scope))); }
        catch (NoSuchFileException absent) { facts.put("index",Map.of()); }
        facts.put("days",days);
        Object asOf = policy.publicationConfirm(facts);
        String day = "day".equals(kind) ? days.get(0) : kind + ":" + period;
        var query = Map.<String,Object>of("path",db.toString(),"scope",scope,"day",day,"latest",false);
        var previous = (List<?>)inventory.inventoryEntries(query);
        var current = previous.isEmpty() ? Map.<String,Object>of() : CatalogManifest.map(previous.get(previous.size()-1));
        // Single sequential pass via unified ExecutionRouter computes BOTH SHA-256 and BT v1 info_hash/.btmeta.
        String relSource = root.toRealPath().relativize(source).toString().replace('\\', '/');
        String creator = args.get("creator") instanceof String c && !c.isBlank() ? c : "FreeQuantDB";
        var createPayload = Map.<String, Object>of("items", List.of(Map.of(
                "path", relSource,
                "piece_size", 262144,
                "creator", creator,
                "include_sha256", true)));
        Map<String, Object> batch = router.execute(
                null, root, "torrent.create_batch", createPayload, java.time.Duration.ofMinutes(30), null,
                validator::executeDataSideCreateTorrents);
        @SuppressWarnings("unchecked")
        var created = ((List<Map<String, Object>>) batch.get("results")).get(0);
        if (!"ok".equals(created.get("status"))) {
            throw new IOException("Failed to hash publication staging file: " + created.get("error"));
        }
        String digest = (String) created.get("sha256");
        String builtInfoHash = (String) created.get("identity");
        byte[] builtMeta = Base64.getDecoder().decode((String) created.get("metadata"));
        long builtSize = ((Number) created.get("size")).longValue();
        var selection = object(args,"selection");
        boolean matching = selection.isEmpty() || sources.entries(db, selection).keySet().equals(new HashSet<>(PublicationPolicy.list(args,"heads")));
        var revision = CatalogManifest.map(policy.publicationRevision(Map.of("matching_sources",matching,
                "matching_digests", args.get("expected") == null || Objects.equals(args.get("expected"),args.get("digests")),
                "same_bytes", digest.equals(current.get("sha256")), "same_day_index",Objects.equals(current.get("daily_sources"),args.get("digests")),
                "requested",args.get("requested"),"current",current.getOrDefault("version",0))));
        var counts = new TreeMap<String,Long>();
        object(args,"counts").forEach((date,raw) -> counts.put(date,CatalogManifest.map(raw).values().stream().mapToLong(n -> ((Number)n).longValue()).sum()));
        var key = List.of(scope, day);
        var active = (String)inventory.inventoryActiveHash(Map.of("path",db.toString(),"key",key));
        boolean reuse = Boolean.TRUE.equals(revision.get("reuse"));
        if (reuse) {
            if (args.get("rollup") != null) policy.publicationAdopt(Map.of("rollup_identity", builtInfoHash.equals(current.get("info_hash"))));
            if (Objects.equals(current.get("info_hash"),active) && proven(root,db,current))
                return result(current,"publish",false,counts);
            policy.publicationAdopt(Map.of("metadata_identity",builtInfoHash.equals(current.get("info_hash"))));
            PublicationReceipts.install(root,current,source,builtMeta);
            return result(current,"activate",true,counts);
        }
        String id = builtInfoHash;
        var e = new LinkedHashMap<String,Object>();
        e.put("scope", scope);
        for (String k : List.of("timezone","source","license","synthetic","schema_hash","complete","published_at","period","rows"))
            e.put(k,args.get(k));
        e.put("trading_date",days.get(0));
        e.put("version",revision.get("version"));
        e.put("file",file);
        e.put("sha256",digest);
        e.put("size",builtSize);
        e.put("info_hash",id);
        e.put("magnet",torrents.torrentMakeMagnet(Map.of("identity",id,"name",source.getFileName().toString(),"trackers",List.of())));
        e.put("schema_version",1);
        e.put("format_version",2);
        e.put("torrent_format","v1");
        e.put("symbols",PublicationPolicy.<String>list(args,"symbols").stream().sorted().toList());
        e.put("period_kind",kind);
        e.put("start_date",days.get(0));
        e.put("end_date",days.get(days.size()-1));
        e.put("trading_days",days);
        e.put("day_groups",args.get("groups"));
        e.put("daily_sources",args.get("digests"));
        e.put("as_of",asOf);
        validateEntry(e, db.toString());
        PublicationReceipts.install(root,e,source,builtMeta);
        var known = previous.stream().map(CatalogManifest::map).filter(v -> id.equals(v.get("info_hash"))).findFirst();
        var same = known.orElse(Map.of());
        String action = (String)policy.publicationActivate(Map.of("known",known.isPresent(),"sparse",Integer.valueOf(2).equals(same.get("schema_version")),
                "days_match",Objects.equals(same.get("daily_sources"),e.get("daily_sources")),"active",id.equals(active)));
        return result(action.equals("register") ? e : same,action,true,counts);
    }

    private boolean proven(Path root, Path db, Map<String,Object> entry) throws IOException {
        var file = (String)entry.get("file");
        var active = inventory.calendarByScope(db, CatalogManifest.requireScope(entry), List.of()).files().get(file);
        Path visible = LocalFileEvidence.checked(root,file), snapshot = SnapshotFiles.immutable(root,entry);
        var stamp = LocalFileEvidence.stamp(visible);
        return active != null && stamp != null && stamp.get(2).longValue() == active.size()
                && LocalFileEvidence.sameMtime(stamp.get(3).longValue(), active.modified())
                && Files.isRegularFile(snapshot,LinkOption.NOFOLLOW_LINKS) && hash(snapshot).equals(entry.get("sha256"))
                && (Files.isSameFile(visible,snapshot) || hash(visible).equals(entry.get("sha256")));
    }

    private static String hash(Path file) throws IOException {return HexFormat.of().formatHex(FileOperations.digest(file));}
    private static Map<String,Object> result(Map<String,Object> entry, String action, boolean staged, Map<String,Long> counts) {
        return Map.of("entry",entry,"action",action,"staged",staged,"counts",counts);
    }
}
