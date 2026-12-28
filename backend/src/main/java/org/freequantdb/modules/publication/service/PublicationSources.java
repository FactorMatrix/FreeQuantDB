package org.freequantdb.modules.publication.service;

import org.freequantdb.modules.catalog.service.PublicationPolicy;

import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.modules.storage.service.SnapshotFiles;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.service.CatalogPresentation;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.api.InventoryReadApi;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.*;

/** Select and verify the active calendar partitions for one reproducible rollup. */
@Service
public class PublicationSources {
    private final InventoryReadApi inventory;
    private final PublicationMirror mirror;
    private final LocalCatalogFiles files;
    private final PublicationPolicy policy;

    public PublicationSources(InventoryReadApi inventory, PublicationMirror mirror, LocalCatalogFiles files,
                              PublicationPolicy policy) {
        this.inventory = inventory;
        this.mirror = mirror;
        this.files = files;
        this.policy = policy;
    }

    Map<String,Map<String,Object>> entries(Path db, Map<String,Object> args) {
        var query = new HashMap<>(args);
        var bounds = CatalogManifest.bounds((String)args.get("period"));
        query.put("path", db.toString());
        query.put("first", bounds.start().toString());
        query.put("last", bounds.end().toString());
        query.put("latest", true);
        var entries = new LinkedHashMap<String,Map<String,Object>>();
        for (Object raw : (List<?>)inventory.inventoryEntries(query)) {
            var entry = CatalogManifest.map(raw);
            if (PublicationPolicy.list(args,"kinds").contains(entry.get("period_kind")))
                entries.put((String)entry.get("info_hash"), entry);
        }
        return entries;
    }

    Map<String,Object> plan(Path root, Path database, Map<String,Map<String,Object>> entries,
                                    Map<String,Object> args) throws IOException {
        String scope = args.get("scope") instanceof String s && !s.isBlank()
                ? s : CatalogManifest.validateScope(args.get("dataset") + "/" + args.get("frequency"));
        var active = inventory.calendarByScope(database, scope, List.of()).files();
        var context = new HashMap<>(args);
        try { context.put("index", files.rawIndex(root, LocalCatalogFiles.indexPath(scope))); }
        catch (NoSuchFileException absent) { context.put("index", Map.of()); }
        var facts = new ArrayList<Map<String,Object>>();
        entries.forEach((id, entry) -> facts.add(Map.of("id", id, "period", entry.get("period"),
                "date", entry.get("trading_date"), "sparse", Integer.valueOf(2).equals(entry.get("schema_version")),
                "days", entry.get("trading_days"), "daily_sources", entry.get("daily_sources"))));
        var verified = new HashMap<String,Boolean>();
        var sealed = new HashMap<String,Boolean>();
        context.put("entries", facts);
        context.put("verified", verified);
        context.put("sealed", sealed);
        while (true) {
            var result = CatalogManifest.map(policy.publicationSources(context));
            var verify = PublicationPolicy.<String>list(result, "verify");
            var receipts = PublicationPolicy.<String>list(result, "receipts");
            if (verify.isEmpty() && receipts.isEmpty()) {
                var inputs = new ArrayList<Map<String,Object>>();
                var digests = new TreeMap<String,Object>();
                for (String id : PublicationPolicy.<String>list(result,"sources")) {
                    var entry = entries.get(id);
                    inputs.add(Map.of("period", entry.get("period"), "info_hash",id, "sha256", entry.get("sha256")));
                    digests.putAll(CatalogPresentation.object(entry,"daily_sources"));
                }
                return Map.of("inputs", inputs, "digests", digests, "heads", entries.keySet());
            }
            for (String id : verify) {
                var entry = entries.get(id);
                String file = (String)entry.get("file");
                var state = active.get(file);
                boolean valid = state != null && id.equals(state.identity())
                        && !Integer.valueOf(2).equals(entry.get("schema_version"))
                        && Objects.equals(entry.get("schema_hash"), args.get("schema_hash"));
                if (valid) {
                    try {
                        Path path = LocalFileEvidence.readable(root, file);
                        var stamp = LocalFileEvidence.stamp(path);
                        valid = stamp != null && stamp.get(2).longValue() == state.size() && stamp.get(3).longValue() == state.modified()
                                && HexFormat.of().formatHex(FileOperations.digest(path)).equals(entry.get("sha256"))
                                && stamp.equals(LocalFileEvidence.stamp(path));
                    } catch (NoSuchFileException missing) { valid = false; }
                }
                verified.put(id, valid);
            }
            for (String id : receipts) {
                var entry = entries.get(id);
                if (Boolean.TRUE.equals(entry.get("complete"))) { sealed.put(id, true); continue; }
                var receipt = mirror.receipt(root, SnapshotFiles.immutable(root, entry), "rollup");
                if (!receipt.isEmpty()) CatalogManifest.rollup((String)entry.get("period"), receipt.get("rollup"));
                sealed.put(id, Boolean.TRUE.equals(receipt.get("sealed")));
            }
        }
    }
}
