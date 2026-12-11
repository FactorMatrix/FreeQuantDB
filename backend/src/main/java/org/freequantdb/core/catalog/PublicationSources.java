package org.freequantdb.core.catalog;

import org.freequantdb.core.files.FileOperations;
import org.freequantdb.core.jobs.AsyncOperations;
import org.freequantdb.core.management.ManagementDomain;
import org.freequantdb.core.storage.InventoryQueryStorage;
import org.freequantdb.core.storage.LocalFileEvidence;
import org.freequantdb.core.storage.SnapshotFiles;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.*;

/** Select and verify the active calendar partitions for one reproducible rollup. */
@Service
public class PublicationSources implements ManagementDomain {
    private final InventoryQueryStorage inventory;
    private final PublicationMirror mirror;
    private final LocalCatalogFiles files;
    private final PublicationPolicy policy;
    private final AsyncOperations jobs;

    public PublicationSources(InventoryQueryStorage inventory, PublicationMirror mirror, LocalCatalogFiles files,
                              PublicationPolicy policy, AsyncOperations jobs) {
        this.inventory = inventory;
        this.mirror = mirror;
        this.files = files;
        this.policy = policy;
        this.jobs = jobs;
    }

    @Override public Set<String> operations() { return Set.of("publication.plan_rollup"); }

    @Override public Object handle(String operation, Map<String,Object> args) {
        return jobs.submit(() -> {
            try {
                Path root = Path.of((String)args.get("root")).toRealPath();
                Path db = LocalFileEvidence.checked(root, ".state/state/index.sqlite3");
                var entries = entries(db,args);
                return plan(root, db, entries, args);
            } catch (IOException error) { throw new UncheckedIOException(error.getMessage(), error); }
        });
    }

    Map<String,Map<String,Object>> entries(Path db, Map<String,Object> args) {
        var query = new HashMap<>(args);
        var bounds = CatalogManifest.bounds((String)args.get("period"));
        query.put("path", db.toString());
        query.put("first", bounds.start().toString());
        query.put("last", bounds.end().toString());
        query.put("latest", true);
        var entries = new LinkedHashMap<String,Map<String,Object>>();
        for (Object raw : (List<?>)inventory.handle("inventory.entries", query)) {
            var entry = CatalogManifest.map(raw);
            if (PublicationPolicy.list(args,"kinds").contains(entry.get("period_kind")))
                entries.put((String)entry.get("info_hash"), entry);
        }
        return entries;
    }

    private Map<String,Object> plan(Path root, Path database, Map<String,Map<String,Object>> entries,
                                    Map<String,Object> args) throws IOException {
        String dataset = (String)args.get("dataset"), frequency = (String)args.get("frequency");
        var active = inventory.calendar(database, dataset, frequency, List.of()).files();
        var context = new HashMap<>(args);
        try { context.put("index", files.rawIndex(root, LocalCatalogFiles.indexPath(dataset + "/" + frequency))); }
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
            var result = CatalogManifest.map(policy.handle("publication.sources", context));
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
