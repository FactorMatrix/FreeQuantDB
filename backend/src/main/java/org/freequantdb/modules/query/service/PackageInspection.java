package org.freequantdb.modules.query.service;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.modules.storage.service.SnapshotFiles;
import org.freequantdb.infrastructure.metainfo.TorrentJobs;
import org.freequantdb.infrastructure.metainfo.TorrentValidation;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.*;
import java.util.*;

/** Verify the active or immutable file before a codec or a user-defined quality callback sees it. */
@Service
public class PackageInspection {
    private final InventoryQueryStorage inventory;
    private final InspectionPolicy policy;
    private final AsyncOperations jobs;

    public PackageInspection(InventoryQueryStorage inventory, InspectionPolicy policy, AsyncOperations jobs) {
        this.inventory = inventory;
        this.policy = policy;
        this.jobs = jobs;
    }

    @SdkOperation("quality.inspect_local")
    public java.util.concurrent.CompletableFuture<Map<String,Object>> inspectLocal(Map<String,Object> args) {
        return jobs.submit(() -> {
            try { return inspect(args); }
            catch (IOException error) { throw new UncheckedIOException(error.getMessage(),error); }
        });
    }

    @SdkOperation("quality.stat_evidence")
    public Map<String,Object> statEvidence(Map<String,Object> args) {
        return stat(args.get("size"), args.get("mtime"), args.get("expected"), map(args.get("cached")));
    }

    @SdkOperation("quality.inspect_result")
    public Map<String,Object> inspectResult(Map<String,Object> args) {
        return finish(map(args.get("evidence")), map(args.get("answer")));
    }

    private Map<String,Object> inspect(Map<String,Object> args) throws IOException {
        Path root = Path.of((String)args.get("root")).toRealPath();
        var entry = map(args.get("entry"));
        String id = (String)entry.get("info_hash");
        Path db = LocalFileEvidence.checked(root,".state/state/index.sqlite3");
        Object active = Files.isRegularFile(db) ? inventory.inventoryActiveHash(Map.of("path",db.toString(),"key",args.get("key"))) : null;
        return inspect(root,entry,active,Boolean.TRUE.equals(args.get("deep")),map(args.get("cached")),Boolean.TRUE.equals(args.get("units")));
    }

    Map<String,Object> inspect(Path root,Map<String,Object> entry,Object active,boolean deep,Map<String,Object> cached,boolean units) throws IOException {
        String id = (String)entry.get("info_hash");
        boolean sparse = Integer.valueOf(2).equals(entry.get("schema_version"));
        Path path;
        List<Number> stamp;
        try {
            path = id.equals(active) ? LocalFileEvidence.readable(root,(String)entry.get("file")) : SnapshotFiles.immutable(root,entry);
            stamp = LocalFileEvidence.stamp(path);
        } catch (NoSuchFileException missing) { path = null; stamp = null; }
        var base = stat(stamp == null ? null : stamp.get(2), stamp == null ? null : stamp.get(3),entry.get("size"),
                deep ? Map.of() : cached);
        if (!deep || stamp == null || "damaged".equals(base.get("file"))) return Map.of("result",base);
        long size = stamp.get(2).longValue();
        if (sparse) { base.put("observed_size",size); base.put("observed_mtime_ns",stamp.get(3)); }
        Boolean digest = entry.get("sha256") == null ? null : HexFormat.of().formatHex(FileOperations.digest(path)).equals(entry.get("sha256"));
        String pieces = "metadata_not_cached";
        if (!Boolean.FALSE.equals(digest)) {
            try {
                Path metadata = SnapshotFiles.metadata(root,entry);
                if (Files.exists(metadata)) {
                    byte[] bytes = TorrentValidation.readMetadata(metadata);
                    var nativeInfo = TorrentValidation.checkedMetadata(bytes,id,Path.of((String)entry.get("file")).getFileName().toString(),entry.get("size"),false);
                    pieces = ((Number)nativeInfo.get("size")).longValue() == size && TorrentJobs.verify(path,bytes) ? "verified" : "damaged";
                }
            } catch (IOException | RuntimeException invalid) { pieces = "torrent_invalid: " + invalid.getMessage(); }
        }
        var evidence = new LinkedHashMap<String,Object>();
        evidence.put("baseline",base);
        evidence.put("digestMatch",digest);
        evidence.put("pieces",pieces);
        evidence.put("sparse",sparse);
        evidence.put("units",units);
        evidence.put("attempted",false);
        var decision = map(policy.qualityDeep(evidence));
        if (!Boolean.TRUE.equals(decision.get("inspect"))) return Map.of("result",decision.get("result"));
        return Map.of("evidence",evidence,"path",path.toString(),"stamp",stamp);
    }

    Map<String,Object> finish(Map<String,Object> initial,Map<String,Object> answer) {
        var evidence = new LinkedHashMap<>(initial);
        evidence.put("attempted",true);
        evidence.put("contentError",answer.get("error"));
        evidence.put("rows",answer.get("rows"));
        var result = new LinkedHashMap<>(map(map(policy.qualityDeep(evidence)).get("result")));
        if (Boolean.TRUE.equals(initial.get("sparse")) && result.containsKey("rows"))
            result.put("trading_days",answer.getOrDefault("days",List.of()));
        return result;
    }

    private Map<String,Object> stat(Object size, Object modified, Object expected, Map<String,Object> cache) {
        if (expected == null) expected = cache.get("size");
        boolean fresh = size != null && equal(size,cache.get("size")) && equal(modified,cache.get("mtime_ns"));
        return new LinkedHashMap<>(map(policy.qualityStat(Map.of("present",size != null,
                "sizeMatches",size != null && (expected == null || equal(size,expected)),
                "fresh",fresh,"full",fresh && "full".equals(cache.getOrDefault("verification","full"))))));
    }

    private static boolean equal(Object a,Object b) { return a instanceof Number x && b instanceof Number y && x.longValue() == y.longValue(); }
    @SuppressWarnings("unchecked")
    private static Map<String,Object> map(Object raw) { return raw instanceof Map<?,?> ? (Map<String,Object>)raw : Map.of(); }
}
