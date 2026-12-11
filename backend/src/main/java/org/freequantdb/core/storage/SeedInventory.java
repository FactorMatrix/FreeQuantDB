package org.freequantdb.core.storage;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.freequantdb.core.jobs.AsyncOperations;
import org.freequantdb.core.management.ManagementDomain;
import org.freequantdb.core.management.SeedingManagement;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Scan a coherent inventory snapshot once to restore the data root's allowed seeds. */
@Service
public class SeedInventory implements ManagementDomain {
    private final InventoryQueryStorage inventory;
    private final SeedingManagement policy;
    private final ObjectMapper mapper;
    private final AsyncOperations jobs;
    private final ExecutorService scans = Executors.newSingleThreadExecutor();

    public SeedInventory(InventoryQueryStorage inventory, SeedingManagement policy, ObjectMapper mapper, AsyncOperations jobs) {
        this.inventory = inventory;
        this.policy = policy;
        this.mapper = mapper;
        this.jobs = jobs;
    }

    @PreDestroy void close() { scans.shutdownNow(); }

    @Override public Set<String> operations() { return Set.of("seeding.scan_inventory"); }

    @Override public Object handle(String operation, Map<String, Object> args) {
        return jobs.submit(scans, () -> scan(args));
    }

    private record Inventory(Map<String, Map<String, Object>> entries, Map<String, Object> verified, Set<String> active) {}

    @SuppressWarnings("unchecked")
    private Map<String, Object> scan(Map<String, Object> args) {
        var files = (Inventory) SqliteAccess.transaction(args.get("path"), true, connection -> {
            var entries = new LinkedHashMap<String, Map<String, Object>>();
            for (Map<?, ?> row : (List<Map<?, ?>>) inventory.active(connection, Map.of())) {
                var body = mapper.readValue((String) row.get("body"), new TypeReference<Map<String, Object>>() {});
                entries.put((String) body.get("info_hash"), body);
            }
            var active = Set.copyOf(entries.keySet());
            var verified = (Map<String, Object>) inventory.verified(connection, null);
            if (!verified.isEmpty()) {
                var history = (Set<?>) policy.handle("seeding.history", Map.of("active", active, "verified", verified.keySet(),
                        "uploading", args.get("uploading"), "keepOld", args.get("keep_old")));
                entries.putAll((Map<String, Map<String, Object>>) inventory.byHash(connection, List.copyOf(history)));
            }
            return new Inventory(entries, verified, active);
        });
        var select = new LinkedHashMap<String, Object>();
        select.put("scopes", args.get("scopes"));
        select.put("start", args.get("start"));
        select.put("end", args.get("end"));
        select.put("entries", files.entries().entrySet().stream().map(row -> selection(row.getKey(), row.getValue())).toList());
        var included = (List<String>) policy.handle("seeding.select", select);
        Path root = Path.of((String) args.get("root")).toAbsolutePath().normalize();
        Map<?, ?> nativeIssues = (Map<?, ?>) args.get("native_issues");
        var observations = new ArrayList<Map<String, Object>>(included.size());
        var details = new HashMap<String, String>();
        for (String id : included) {
            var observation = new LinkedHashMap<String, Object>();
            observation.put("id", id);
            observation.put("nativeError", nativeIssues.containsKey(id));
            var body = files.entries().get(id);
            try {
                var stamps = new ArrayList<Map<String, Object>>(2);
                stamps.add(stamp(SnapshotFiles.immutable(root, body)));
                if (files.active().contains(id)) stamps.add(stamp(SnapshotFiles.visible(root, body)));
                observation.put("files", stamps);
                observation.put("metadata", Files.isRegularFile(SnapshotFiles.metadata(root, body), LinkOption.NOFOLLOW_LINKS));
                if (files.verified().get(id) instanceof Map<?, ?> evidence)
                    observation.put("verified", Map.of("size", evidence.get("size"), "mtime", evidence.get("mtime_ns")));
            } catch (NoSuchFileException error) {
                observation.put("error", "published_but_local_missing");
            } catch (IOException | IllegalArgumentException error) {
                observation.put("error", "data_invalid");
                details.put(id, String.valueOf(error.getMessage()));
            }
            observations.add(observation);
        }
        var rejected = (Map<?, ?>) policy.handle("seeding.classify", Map.of("entries", observations));
        var ready = new LinkedHashMap<String, Object>();
        var issues = new ArrayList<Map<String, Object>>();
        for (String id : included) {
            var body = files.entries().get(id);
            Object reason = rejected.get(id);
            if (reason == null) {
                var seed = new LinkedHashMap<String, Object>();
                seed.put("info_hash", id);
                seed.put("file", body.get("file"));
                seed.put("magnet", body.getOrDefault("magnet", ""));
                seed.put("size", body.get("size"));
                ready.put(id, seed);
            } else {
                var issue = new LinkedHashMap<String, Object>();
                issue.put("entry", body);
                issue.put("reason", reason);
                if ("data_invalid".equals(reason)) issue.put("detail", details.getOrDefault(id,
                        nativeIssues.containsKey(id) ? String.valueOf(nativeIssues.get(id)) : ""));
                issues.add(issue);
            }
        }
        return Map.of("candidates", ready, "issues", issues);
    }

    private static Map<String, Object> selection(String id, Map<String, Object> entry) {
        var result = new LinkedHashMap<String, Object>();
        result.put("id", id);
        result.put("scope", entry.get("dataset") + "/" + entry.get("frequency"));
        result.put("first", entry.get("start_date"));
        result.put("last", entry.get("end_date"));
        return result;
    }

    private static Map<String, Object> stamp(Path file) throws IOException {
        List<Number> value;
        try { value = LocalFileEvidence.stamp(file); }
        catch (LocalFileEvidence.NotRegular error) {
            return Map.of("regular", false, "device", "", "inode", "", "size", 0, "mtime", 0);
        }
        if (value == null) throw new NoSuchFileException(file.toString());
        return Map.of("regular", true, "device", value.get(0).toString(), "inode", value.get(1).toString(),
                "size", value.get(2), "mtime", value.get(3));
    }
}
