package org.freequantdb.core.storage;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.freequantdb.core.catalog.EntryContract;
import org.freequantdb.core.catalog.LocalCatalogScan;
import org.freequantdb.core.catalog.MagnetEntries;
import org.freequantdb.core.files.FileOperations;
import org.freequantdb.core.gateway.NativeBridge;
import org.freequantdb.core.jobs.AsyncOperations;
import org.freequantdb.core.management.DownloadManagement;
import org.freequantdb.core.management.ManagementDomain;
import org.freequantdb.core.management.ProviderAdmission;
import org.freequantdb.core.management.SeedingManagement;
import org.freequantdb.core.query.MarketDefinitions;
import org.freequantdb.core.torrent.TorrentJobs;
import org.freequantdb.core.torrent.TorrentValidation;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/** Explicitly admit local bytes for sharing; no downloads or network metadata lookup are performed. */
@Service
public final class SeedPreparation implements ManagementDomain {
    private final LocalCatalogScan catalog;
    private final InventoryQueryStorage inventory;
    private final TaskStorage tasks;
    private final MarketDefinitions definitions;
    private final SnapshotFiles snapshots;
    private final ProviderAdmission admission;
    private final SeedingManagement seeding;
    private final NativeBridge bridge;
    private final ObjectMapper mapper;
    private final AsyncOperations jobs;
    private final ExecutorService workers = Executors.newFixedThreadPool(2);
    private final ConcurrentMap<String, AtomicBoolean> running = new ConcurrentHashMap<>();

    public SeedPreparation(LocalCatalogScan catalog, InventoryQueryStorage inventory, TaskStorage tasks,
                           MarketDefinitions definitions, SnapshotFiles snapshots, ProviderAdmission admission,
                           SeedingManagement seeding, NativeBridge bridge, ObjectMapper mapper, AsyncOperations jobs) {
        this.catalog = catalog;
        this.inventory = inventory;
        this.tasks = tasks;
        this.definitions = definitions;
        this.snapshots = snapshots;
        this.admission = admission;
        this.seeding = seeding;
        this.bridge = bridge;
        this.mapper = mapper;
        this.jobs = jobs;
    }

    @PreDestroy void close() { running.values().forEach(cancel -> cancel.set(true)); workers.shutdownNow(); }

    @Override public Set<String> operations() { return Set.of("provider.open_preparation", "provider.prepare_inventory", "provider.cancel_preparation"); }

    @Override public Object handle(String operation, Map<String, Object> args) {
        String key = (String) args.get("callback");
        if (operation.equals("provider.open_preparation")) {
            if (running.putIfAbsent(key,new AtomicBoolean()) != null) throw new IllegalArgumentException("Seed preparation already running");
            return true;
        }
        if (operation.equals("provider.cancel_preparation")) {
            var cancel = running.remove(key);
            if (cancel != null) cancel.set(true);
            return true;
        }
        var guard = new WorkerRoot(Path.of((String) args.get("root")));
        var cancelled = running.get(key);
        if (cancelled == null) return jobs.submit(() -> Map.of("cancelled",true));
        return jobs.submit(workers, () -> {
            try { return new Admission(guard, args, cancelled).run(); }
            catch (IOException error) { throw new UncheckedIOException(error); }
            finally { running.remove(key, cancelled); }
        });
    }

    private record Metadata(byte[] bytes, long size, boolean rebuilt) {}

    private static Metadata metadata(Path root, Map<String, Object> entry, Path file, String creator) throws IOException {
        Path cached = SnapshotFiles.metadata(root, entry);
        String id = (String) entry.get("info_hash"), name = file.getFileName().toString();
        if (Files.exists(cached)) {
            try {
                byte[] bytes = TorrentValidation.readMetadata(cached);
                var checked = TorrentValidation.checkedMetadata(bytes, id, name, entry.get("size"), false);
                return new Metadata(bytes, ((Number) checked.get("size")).longValue(), false);
            } catch (IOException | RuntimeException error) {
                throw new IOException("invalid_torrent_metadata: " + error.getMessage(), error);
            }
        }
        var made = TorrentJobs.create(file, 256 * 1024, creator);
        if (!id.equals(made.identity()))
            throw new IOException("missing_torrent_metadata: original info-hash cannot be reconstructed");
        byte[] bytes = made.bytes();
        var checked = TorrentValidation.checkedMetadata(bytes, id, name, entry.get("size"), false);
        try { FileOperations.writeAtomic(cached, bytes, true); }
        catch (FileAlreadyExistsException race) {
            bytes = TorrentValidation.readMetadata(cached);
            checked = TorrentValidation.checkedMetadata(bytes, id, name, entry.get("size"), false);
        }
        return new Metadata(bytes, ((Number) checked.get("size")).longValue(), true);
    }

    @SuppressWarnings("unchecked")
    private final class Admission {
        final WorkerRoot guard;
        final Path root;
        final String db, callback, primary, creator;
        final Map<String,Object> settings;
        final AtomicBoolean cancelled;
        final boolean old;
        final Map<String, Map<String,Object>> candidates = new LinkedHashMap<>();
        final Map<List<?>,String> active = new HashMap<>();
        final Map<String,Map<?,?>> contracts = new HashMap<>();
        final List<Map<String,Object>> issues = new ArrayList<>();
        final Set<String> ready = new HashSet<>();
        Map<String,Map<String,Object>> evidence;
        int checked, rebuilt;

        Admission(WorkerRoot guard, Map<String,Object> args, AtomicBoolean cancelled) throws IOException {
            this.guard = guard; this.root = guard.checked(); this.cancelled = cancelled;
            db = LocalFileEvidence.checked(root, ".state/state/index.sqlite3").toString();
            settings = (Map<String,Object>) args.get("settings");
            callback = (String) args.get("callback");
            creator = (String) args.get("creator"); primary = (String) args.get("primary");
            old = Boolean.TRUE.equals(settings.get("seed_old_versions"));
        }

        Map<String,Object> run() throws IOException {
            var packages = (List<Map<String,Object>>) catalog.scan(Map.of("root", root.toString(), "primary", primary)).get("packages");
            for (var row : (List<Map<String,Object>>) inventory.handle("inventory.entries", Map.of("path",db,"latest",!old)))
                candidates.put((String) row.get("info_hash"), row);
            loadActive(!old);
            evidence = (Map<String,Map<String,Object>>) inventory.handle("inventory.verified", Map.of("path",db));
            for (var row : packages) {
                if (cancelled.get()) break;
                discover(row);
            }
            for (var entry : candidates.values()) {
                if (cancelled.get()) break;
                if (!SeedingManagement.selected(entry, settings)) continue;
                guard.checked();
                checked++;
                String id = (String) entry.get("info_hash");
                var task = (Map<?,?>) tasks.handle("storage.task_get", Map.of("path",db,"id",id));
                if (task != null && !DownloadManagement.permitsLocalVerification(task.get("status"))) {
                    issues.add(Map.of("reason","active_download","entry",entry));
                    continue;
                }
                try { check(id, entry); }
                catch (IOException | RuntimeException error) {
                    String detail = String.valueOf(error.getMessage());
                    Object reason = admission.handle("provider.issue", Map.of("code", detail.split(":",2)[0]));
                    issues.add(Map.of("entry",entry,"reason",reason,"detail",detail));
                }
            }
            loadActive(false);
            var reasons = issues.stream().map(issue -> issue.get("reason")).distinct().toList();
            var result = new LinkedHashMap<>((Map<String,Object>) seeding.handle("seeding.prepared",
                    Map.of("ready",ready,"active",active.values(),"keepOld",old,"reasons",reasons)));
            result.put("checked",checked); result.put("prepared",rebuilt); result.put("issues",issues);
            return result;
        }

        void loadActive(boolean add) throws IOException {
            active.clear();
            for (var row : (List<Map<String,Object>>) inventory.handle("inventory.active", Map.of("path",db))) {
                var body = mapper.readValue((String)row.get("body"), new TypeReference<Map<String,Object>>() {});
                String id = (String) body.get("info_hash");
                active.put(InventoryStorage.key(body),id);
                if (add) candidates.put(id,body);
            }
        }

        void discover(Map<String,Object> row) {
            String id = (String) row.get("info_hash");
            var scopes = (List<?>) settings.get("provider_scopes");
            if (id == null || candidates.containsKey(id) || (!scopes.isEmpty() && !scopes.contains(row.get("scope")))) return;
            String file = (String) row.get("file");
            try {
                if (!Files.isRegularFile(LocalFileEvidence.readable(root,file))) return;
                var entry = MagnetEntries.entry((String)row.get("dataset"), (String)row.get("frequency"),
                        (String)row.get("period"), (String)row.get("magnet"));
                entry.put("size",row.get("size_bytes"));
                if (!SeedingManagement.selected(entry,settings)) return;
                EntryContract.validate(entry,definitions,db);
                guard.checked();
                var saved = (Map<String,Object>) tasks.handle("storage.inventory_write",Map.of("path",db,"entry",entry));
                candidates.put(id,saved);
            } catch (java.nio.file.NoSuchFileException absent) {
                // A remote package with no local payload is not an admission candidate.
            } catch (IOException | RuntimeException error) {
                issues.add(Map.of("reason","catalog_invalid","file",file,"detail",String.valueOf(error.getMessage())));
            }
        }

        void check(String id, Map<String,Object> entry) throws IOException {
            String current = active.get(InventoryStorage.key(entry));
            Path immutable = SnapshotFiles.immutable(root,entry);
            Path file = immutable;
            if (id.equals(current) || !Files.isRegularFile(immutable) && current == null) {
                try { file = LocalFileEvidence.readable(root,(String)entry.get("file")); }
                catch (java.nio.file.NoSuchFileException absent) { file = null; }
            }
            if (file == null || !Files.isRegularFile(file)) {
                issues.add(Map.of("reason","published_but_local_missing","entry",entry));
                return;
            }
            var before = LocalFileEvidence.stamp(file);
            var original = file.equals(immutable) ? before : LocalFileEvidence.stamp(immutable);
            var verified = evidence.get(id);
            boolean fresh = verified != null && original != null && before != null && entry.get("size") instanceof Number length
                    && before.get(2).longValue() == length.longValue() && before.get(2).longValue() == ((Number)verified.get("size")).longValue()
                    && before.get(3).longValue() == ((Number)verified.get("mtime_ns")).longValue()
                    && before.subList(2,4).equals(original.subList(2,4));
            boolean sparse = Integer.valueOf(2).equals(entry.get("schema_version"));
            if (!sparse) {
                var facts = contract(entry);
                var proof = new HashMap<String,Object>();
                proof.put("units",facts.get("units"));
                for (String key : List.of("timezone","source","license","synthetic"))
                    proof.put(key,Objects.equals(entry.get(key),facts.get(key)));
                proof.put("schema", "".equals(entry.get("schema_hash")) || ((List<?>)facts.get("hashes")).contains(entry.get("schema_hash")));
                admission.handle("provider.provenance",proof);
                fresh &= verified != null && "full".equals(verified.get("verification"));
                if (!fresh) {
                    if (before == null || before.get(2).longValue() != ((Number)entry.get("size")).longValue()
                            || !HexFormat.of().formatHex(FileOperations.digest(file)).equals(entry.get("sha256")))
                        throw new IOException("data_invalid: local bytes differ from the trusted publication");
                    callback("quality", entry, file);
                }
            }
            if (cancelled.get()) return;
            var meta = metadata(guard.checked(),entry,file,creator);
            if ((!fresh || !sparse && meta.rebuilt()) && !TorrentJobs.verify(file,meta.bytes()))
                throw new IOException("data_invalid: local BT piece hashes differ");
            var after = sparse ? null : LocalFileEvidence.stamp(file);
            if (!sparse && (after == null || !before.subList(0,4).equals(after.subList(0,4))))
                throw new IOException("file_changed_during_check");
            if (cancelled.get()) return;
            if (sparse) {
                if (!fresh) snapshots.acceptDownload(guard.checked(),entry,file,meta.size());
            } else if (!fresh || !id.equals(current)) {
                EntryContract.validate(entry,definitions,db);
                SnapshotFiles.stage(guard.checked(),entry,file);
                if (!fresh) callback("verify",entry,file);
                if (cancelled.get()) return;
                snapshots.activateVerified(guard.checked(),entry);
            }
            ready.add(id);
            if (meta.rebuilt()) rebuilt++;
        }

        Map<?,?> contract(Map<String,Object> entry) throws IOException {
            String scope = entry.get("dataset") + "/" + entry.get("frequency");
            var found = contracts.get(scope);
            if (found != null) return found;
            var value = (Map<?,?>) callback("contract",entry,root);
            contracts.put(scope,value);
            return value;
        }

        Object callback(String action, Map<String,Object> entry, Path file) throws IOException {
            var reply = bridge.invoke("job.execute",Map.of("callback",callback,"action",action,"entry",entry,"file",file.toString()));
            if (reply.status() != 200) throw new IOException(reply.value() instanceof Map<?,?> error
                    ? String.valueOf(error.get("error")) : "Provider validation bridge is unavailable");
            return reply.value();
        }
    }
}
