package org.freequantdb.modules.storage.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.infrastructure.sqlite.RootFileLock;
import org.freequantdb.infrastructure.sqlite.SqliteAccess;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.metainfo.TorrentValidation;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.storage.model.EntryContract;
import org.freequantdb.modules.catalog.model.InventoryRevisions;
import org.freequantdb.modules.market.service.MarketDefinitions;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;
import org.freequantdb.modules.storage.repository.InventoryStorage;
import org.freequantdb.modules.storage.repository.InventoryVerificationStorage;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Commit visible package names and their SQLite pointers with a repair journal. */
@Service
public class SnapshotFiles {
    private final AsyncOperations jobs;
    private final InventoryQueryStorage queries;
    private final InventoryVerificationStorage inventory;
    private final InventoryStorage versions;
    private final InventoryRevisions revisions;
    private final LocalRemovalFiles removals;
    private final ObjectMapper mapper;
    private final MarketDefinitions definitions;
    private final DatasetRegistryApi registry;

    public SnapshotFiles(AsyncOperations jobs, InventoryQueryStorage queries, InventoryVerificationStorage inventory,
                         InventoryStorage versions,
                         InventoryRevisions revisions, LocalRemovalFiles removals, ObjectMapper mapper,
                         MarketDefinitions definitions, DatasetRegistryApi registry) {
        this.jobs = jobs;
        this.queries = queries;
        this.inventory = inventory;
        this.versions = versions;
        this.revisions = revisions;
        this.removals = removals;
        this.mapper = mapper;
        this.definitions = definitions;
        this.registry = registry;
    }

    private void validateEntry(Path root, Map<String, Object> entry) throws IOException {
        String scope = CatalogManifest.requireScope(entry);
        boolean supported = Integer.valueOf(2).equals(entry.get("schema_version"))
                || definitions.supportsScope(scope)
                || registry.hasScope(database(root), scope);
        EntryContract.validate(entry, supported);
    }

    @SdkOperation("snapshot.stage")
    public CompletableFuture<Map<String,Object>> snapshotStage(Map<String, Object> args) {
        return jobs.io(() -> stage(root(args), entry(args.get("entry")), Path.of((String)args.get("source"))));
    }

    @SdkOperation("snapshot.activate")
    public CompletableFuture<Map<String,Object>> snapshotActivate(Map<String, Object> args) {
        return locked(root(args), root -> activate(root, entry(args.get("entry")), args));
    }

    @SdkOperation("snapshot.accept_bt")
    public CompletableFuture<Map<String,Object>> snapshotAcceptBt(Map<String, Object> args) {
        return locked(root(args), root -> acceptBt(root, entry(args.get("entry")), args));
    }

    @SdkOperation("snapshot.rollback")
    public CompletableFuture<Map<String,Object>> snapshotRollback(Map<String, Object> args) {
        return locked(root(args), root -> rollback(root, entry(args.get("entry")), args));
    }

    public CompletableFuture<Map<String,Object>> snapshotRecover(Map<String, Object> args) {
        return locked(root(args), this::recoverAll);
    }

    private static Path root(Map<String,Object> args) {
        return Path.of((String)args.get("root")).toAbsolutePath().normalize();
    }

    @FunctionalInterface
    private interface Mutation { Map<String,Object> apply(Path root) throws IOException; }

    private CompletableFuture<Map<String,Object>> locked(Path root, Mutation change) {
        return jobs.io(() -> {
            try (var ignored = RootFileLock.acquire(LocalFileEvidence.checked(root, ".state/state/market-publish.lock"))) {
                return change.apply(root);
            }
        });
    }

    public static Map<String, Object> stage(Path root, Map<String, Object> entry, Path source) throws IOException {
        Path target = immutable(root, entry);
        if (!matchesHash(source, entry))
            throw new IllegalArgumentException("Staged market file does not match the trusted manifest");
        if (!Files.exists(target, LinkOption.NOFOLLOW_LINKS)) FileOperations.installImmutable(source, target, true);
        else if (!matchesHash(target, entry)) FileOperations.atomicLink(source, target, true);
        return Map.of("path", target.toString());
    }

    private Map<String, Object> activate(Path root, Map<String, Object> entry, Map<String, Object> args) throws IOException {
        Object sourceValue = args.get("bt_source");
        Path btSource = sourceValue instanceof String value ? Path.of(value) : null;
        Path source = immutable(root, entry), visible = visible(root, entry);
        Path journal = journal(root, journalName(entry));
        var previous = active(root, entry);
        String verification = (String) args.get("verification");
        String verifiedSha256 = args.get("verified_sha256") instanceof String s && !s.isBlank() ? s : null;
        if (btSource == null) {
            TorrentValidation.checkCached(metadata(root, entry), identity(entry), visible.getFileName().toString(), entry.get("size"));
            if (!matchesHash(source, entry))
                throw new IllegalArgumentException("Validated immutable market snapshot is missing or changed");
        }
        if (previous != null && InventoryRevisions.compare(rank(previous), rank(entry)) > 0) {
            record(root, entry, source, verification, false, verifiedSha256);
            return Map.of("active", false);
        }
        if (previous == null && Files.exists(visible, LinkOption.NOFOLLOW_LINKS)) {
            if (btSource == null && !matchesHash(visible, entry))
                throw new IllegalArgumentException("Unregistered canonical file exists; clear obsolete data before publishing");
            if (btSource != null && !Files.isSameFile(visible, source) && !Files.isSameFile(visible, btSource))
                throw new IllegalArgumentException("unregistered_local_file: move the existing local file or verify it before downloading");
        }
        var body = new LinkedHashMap<String, Object>();
        body.put("old", previous);
        body.put("new", entry);
        body.put("bt_transfer", btSource != null);
        FileOperations.writeAtomic(journal, mapper.writeValueAsBytes(body), false);
        boolean skipVisibleRelink = btSource != null && Files.isRegularFile(visible, LinkOption.NOFOLLOW_LINKS)
                && Files.isSameFile(visible, btSource) && Files.mismatch(source, visible) == -1L;
        try {
            if (!skipVisibleRelink && (!Files.isRegularFile(visible, LinkOption.NOFOLLOW_LINKS) || !Files.isSameFile(source, visible))) {
                FileOperations.atomicLink(source, visible, btSource == null);
            }
            if (!record(root, entry, visible, verification, true, verifiedSha256)) {
                restore(root, visible, active(root, entry), btSource == null);
                Files.delete(journal);
                return Map.of("active", false);
            }
        } catch (IOException | RuntimeException error) {
            try {
                restore(root, visible, previous, btSource == null);
                Files.deleteIfExists(journal);
            } catch (IOException | RuntimeException recoveryError) {
                error.addSuppressed(recoveryError);
            }
            throw error;
        }
        Files.delete(journal);
        return Map.of("active", true);
    }

    @FunctionalInterface public interface Receipt { void write(Map<String,Object> entry) throws IOException; }

    /** Keep the prior active revision and its visible file if publishing the new descriptor fails. */
    public Map<String,Object> commitPublication(Path root, Map<String,Object> incoming, boolean register, Receipt receipt) throws IOException {
        validateEntry(root, incoming);
        try (var ignored = RootFileLock.acquire(LocalFileEvidence.checked(root, ".state/state/market-publish.lock"))) {
            var previous = active(root, incoming);
            var database = database(root);
            String hash = identity(incoming);
            boolean known = entry(queries.inventoryByHash(Map.of("path",database,"ids",List.of(hash)))).containsKey(hash);
            var published = incoming;
            try {
                if (register) published = entry(SqliteAccess.transaction(database,false,connection -> versions.write(connection,incoming)));
                if (Boolean.TRUE.equals(activate(root,published,Map.of("verification","full")).get("active"))) receipt.write(published);
                return published;
            } catch (IOException | RuntimeException failure) {
                var undo = new LinkedHashMap<String,Object>();
                undo.put("previous",previous);
                undo.put("keep_entry",known);
                try { rollback(root,published,undo); } catch (IOException | RuntimeException error) { failure.addSuppressed(error); }
                throw failure;
            }
        }
    }

    public void activateVerified(Path root, Map<String, Object> entry) throws IOException {
        try (var ignored = RootFileLock.acquire(LocalFileEvidence.checked(root, ".state/state/market-publish.lock"))) {
            activate(root, entry, Map.of("verification", "full"));
        }
    }

    public boolean recordAudit(Path root,Map<String,Object> entry,Path checked,List<Number> stamp) throws IOException {
        try (var ignored = RootFileLock.acquire(LocalFileEvidence.checked(root,".state/state/market-publish.lock"))) {
            if (!stamp.equals(LocalFileEvidence.stamp(checked))) return false;
            Path canonical = visible(root,entry);
            Object active = queries.inventoryActiveHash(Map.of("path",database(root),"key",InventoryStorage.key(entry)));
            if (identity(entry).equals(active) && Files.isSameFile(checked,canonical))
                return record(root,entry,Map.of("size",stamp.get(2),"mtime_ns",stamp.get(3)),"full",true);
            activate(root,entry,Map.of("verification","full"));
            return true;
        }
    }

    public Map<String, Object> acceptDownload(Path root, Map<String, Object> entry, Path source, long nativeSize) throws IOException {
        return acceptAdopted(root, entry, source, nativeSize, true, "bt", null);
    }

    /**
     * Atomically install and activate any verified local package (from BT download, SMB share,
     * manual copy, or local generation) under the root publication lock.
     */
    public Map<String, Object> acceptAdopted(
            Path root, Map<String, Object> entry, Path source, long size, boolean hasMagnet,
            String verification, String verifiedSha256)
            throws IOException {
        try (var ignored = RootFileLock.acquire(LocalFileEvidence.checked(root, ".state/state/market-publish.lock"))) {
            var args = new LinkedHashMap<String, Object>();
            args.put("source", source.toString());
            args.put("size", size);
            args.put("has_magnet", hasMagnet);
            args.put("verification", verification);
            if (verifiedSha256 != null && !verifiedSha256.isBlank()) {
                args.put("verified_sha256", verifiedSha256);
            }
            return entry(acceptVerifiedLocal(root, entry, args).get("entry"));
        }
    }

    /**
     * Register and activate a package in SQLite ONLY after its visible file, immutable snapshot,
     * and optional {@code .btmeta} have already been cryptographically verified and atomically
     * materialized on the data host (local or remote). Performs zero data-directory I/O.
     */
    public Map<String, Object> commitDataSideAdopted(
            Path root,
            Map<String, Object> incoming,
            long size,
            long mtimeNs,
            String verification,
            String verifiedSha256) throws IOException {
        validateEntry(root, incoming);
        if (size <= 0) {
            throw new IllegalArgumentException("Adopted package size must be positive");
        }
        try (var ignored = RootFileLock.acquire(LocalFileEvidence.checked(root, ".state/state/market-publish.lock"))) {
            String database = database(root);
            var entry = entry(SqliteAccess.transaction(
                    database, true, connection -> versions.resolve(connection, incoming).entry()));
            if (entry.get("size") instanceof Number expected && expected.longValue() != size) {
                throw new IllegalArgumentException("Local package length disagrees with verified metadata");
            }
            var sized = new LinkedHashMap<>(entry);
            if (sized.get("size") == null) {
                sized.put("size", size <= Integer.MAX_VALUE ? (Object) (int) size : Long.valueOf(size));
            }
            var registered = entry(SqliteAccess.transaction(
                    database, false, connection -> versions.write(connection, sized)));
            var previous = active(root, registered);
            boolean activate = previous == null
                    || InventoryRevisions.compare(rank(previous), rank(registered)) <= 0;
            String method = verification != null && !verification.isBlank() ? verification : "full";
            record(root, registered, Map.of("size", size, "mtime_ns", mtimeNs), method, activate, verifiedSha256);
            return registered;
        }
    }

    /**
     * Update SQLite {@code verified}/{@code active} evidence after an audit check whose files were
     * verified on the data host (local or remote). Performs zero data-directory I/O.
     */
    public boolean recordDataSideAudit(Path root, Map<String, Object> entry, long size, long mtimeNs)
            throws IOException {
        try (var ignored = RootFileLock.acquire(LocalFileEvidence.checked(root, ".state/state/market-publish.lock"))) {
            String db = database(root);
            Object currentActive = queries.inventoryActiveHash(
                    Map.of("path", db, "key", InventoryStorage.key(entry)));
            boolean activate = identity(entry).equals(currentActive) || currentActive == null;
            return record(root, entry, Map.of("size", size, "mtime_ns", mtimeNs), "full", activate, null);
        }
    }

    private String journalName(Map<String, Object> entry) throws IOException {
        // These three identifiers use the ASCII scope and period grammar. Existing journals use
        // the JSON array form with one space after each comma.
        var key = InventoryStorage.key(entry);
        var parts = new java.util.ArrayList<String>(3);
        for (Object item : key) parts.add(mapper.writeValueAsString(item));
        var encoded = ("[" + String.join(", ", parts) + "]").getBytes(java.nio.charset.StandardCharsets.UTF_8);
        try {
            return HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(encoded)) + ".json";
        } catch (java.security.NoSuchAlgorithmException error) {
            throw new IllegalStateException(error);
        }
    }

    private Map<String, Object> acceptBt(Path root, Map<String, Object> incoming, Map<String, Object> args) throws IOException {
        var opts = new LinkedHashMap<>(args);
        opts.put("has_magnet", true);
        opts.put("verification", "bt");
        return acceptVerifiedLocal(root, incoming, opts);
    }

    private Map<String, Object> acceptVerifiedLocal(Path root, Map<String, Object> incoming, Map<String, Object> args) throws IOException {
        validateEntry(root, incoming);
        boolean hasMagnet = !Boolean.FALSE.equals(args.get("has_magnet"));
        Path source = Path.of((String) args.get("source")).toAbsolutePath();
        String name = visible(root, incoming).getFileName().toString();
        if (!source.getFileName().toString().equals(name) || !Files.isRegularFile(source, LinkOption.NOFOLLOW_LINKS))
            throw new IllegalArgumentException("Local package file is missing or does not match expected name");
        var before = LocalFileEvidence.stamp(source);
        Object length = args.get("size");
        if (before == null || !(length instanceof Integer || length instanceof Long)
                || ((Number) length).longValue() <= 0 || before.get(2).longValue() != ((Number) length).longValue())
            throw new IllegalArgumentException("Local package file size does not match verified evidence");
        long size = ((Number) length).longValue();
        Object database = database(root);
        var entry = entry(SqliteAccess.transaction(database, true, connection -> versions.resolve(connection, incoming).entry()));
        if (entry.get("size") instanceof Number expected && expected.longValue() != size)
            throw new IllegalArgumentException("Local package length disagrees with verified metadata");
        if (hasMagnet) {
            TorrentValidation.checkCached(metadata(root, entry), identity(entry), name, size);
        }
        Path saved = immutable(root, entry);
        Object evidence = queries.inventoryVerified(Map.of("path", database, "id", identity(entry)));
        String method = args.get("verification") instanceof String v && !v.isBlank() ? v : (hasMagnet ? "bt" : "full");
        if (Files.isRegularFile(saved, LinkOption.NOFOLLOW_LINKS) && Files.isSameFile(source, saved)) {
            if (evidence instanceof Map<?, ?> verified && "full".equals(verified.get("verification"))) {
                method = "full";
            }
        } else if (Files.isRegularFile(saved, LinkOption.NOFOLLOW_LINKS) && evidence instanceof Map<?, ?> verified
                && ((Number) verified.get("size")).longValue() == size
                && stat(saved).entrySet().stream().allMatch(item -> verified.get(item.getKey()) instanceof Number value
                        && value.longValue() == ((Number) item.getValue()).longValue())
                && Files.mismatch(source, saved) == -1L) {
            if ("full".equals(verified.get("verification"))) method = "full";
        } else {
            FileOperations.atomicLink(source, saved, false);
        }
        var after = LocalFileEvidence.stamp(source);
        if (after == null || !before.subList(0, 4).equals(after.subList(0, 4)) || Files.size(saved) != size)
            throw new IllegalArgumentException("Local package payload changed while activating");
        var sized = new LinkedHashMap<>(entry);
        if (sized.get("size") == null)
            sized.put("size", size <= Integer.MAX_VALUE ? (Object) (int) size : Long.valueOf(size));
        var registered = entry(SqliteAccess.transaction(database, false, connection -> versions.write(connection, sized)));
        var activateArgs = new LinkedHashMap<String, Object>();
        activateArgs.put("bt_source", source.toString());
        activateArgs.put("verification", method);
        if (args.get("verified_sha256") instanceof String sha && !sha.isBlank()) {
            activateArgs.put("verified_sha256", sha);
        }
        activate(root, registered, activateArgs);
        return Map.of("entry", registered);
    }

    private Map<String, Object> rollback(Path root, Map<String, Object> entry, Map<String, Object> args) throws IOException {
        var key = InventoryStorage.key(entry);
        var current = active(root, entry);
        var previous = entry(args.get("previous"));
        String id = identity(entry);
        var update = new LinkedHashMap<String, Object>();
        update.put("path", database(root));
        update.put("key", key);
        update.put("id", id);
        update.put("previous", previous == null ? null : identity(previous));
        update.put("keep_entry", args.get("keep_entry"));
        if (current != null && !id.equals(identity(current))
                && (previous == null || !identity(previous).equals(identity(current))))
            throw new IllegalArgumentException("Publication advanced concurrently; cannot roll it back");
        if (current != null && id.equals(identity(current))) {
            Path visible = visible(root, entry);
            restore(root, visible, previous, true);
            if (previous != null) update.putAll(stat(visible));
        }
        inventory.inventoryRollback(update);
        return Map.of("rolled_back", true);
    }

    private Map<String, Object> recoverAll(Path root) throws IOException {
        Path directory = LocalFileEvidence.checked(root, ".state/commits");
        try (var journals = Files.newDirectoryStream(directory, "*.json")) {
            for (Path path : journals) {
                String name = path.getFileName().toString();
                if (name.startsWith("local-delete-")) removals.recover(root, name);
                else recover(root, name);
            }
        }
        return Map.of("recovered", true);
    }

    private void recover(Path root, String name) throws IOException {
        Path journal = journal(root, name);
        var body = mapper.readValue(journal.toFile(), new TypeReference<Map<String, Object>>() {});
        var candidate = entry(body.get("new"));
        var current = active(root, candidate);
        var restore = current != null && identity(current).equals(identity(candidate)) ? candidate : entry(body.get("old"));
        if (restore != null || current == null) {
            boolean verify = !Boolean.TRUE.equals(body.get("bt_transfer"));
            if (verify && restore != null) {
                Object evidence = queries.inventoryVerified(Map.of("path", database(root), "id", identity(restore)));
                verify = !(evidence instanceof Map<?, ?> row && "bt".equals(row.get("verification")));
            }
            restore(root, visible(root, candidate), restore, verify);
        }
        Files.delete(journal);
    }

    private static void restore(Path root, Path visible, Map<String, Object> entry, boolean verify) throws IOException {
        if (entry == null) Files.deleteIfExists(visible);
        else {
            if (!visible.equals(visible(root, entry))) throw new IllegalArgumentException("Invalid snapshot recovery file");
            FileOperations.atomicLink(immutable(root, entry), visible, verify);
        }
    }

    private boolean record(Path root, Map<String, Object> entry, Path file, String verification, boolean activate, String verifiedSha256) throws IOException {
        return record(root, entry, stat(file), verification, activate, verifiedSha256);
    }

    private boolean record(Path root, Map<String, Object> entry, Map<String, Object> verified, String verification, boolean activate) throws IOException {
        return record(root, entry, verified, verification, activate, null);
    }

    private boolean record(Path root, Map<String, Object> entry, Map<String, Object> verified, String verification, boolean activate, String verifiedSha256) throws IOException {
        var update = new LinkedHashMap<>(verified);
        update.put("id", identity(entry));
        update.put("path", database(root));
        update.put("key", InventoryStorage.key(entry));
        update.put("scope", CatalogManifest.requireScope(entry));
        update.put("verification", verification);
        update.put("activate", activate);
        Object sha = verifiedSha256 != null ? verifiedSha256 : entry.get("sha256");
        if (sha instanceof String s && !s.isBlank()) update.put("verified_sha256", s);
        update.putAll(revision(entry));
        return Boolean.TRUE.equals(inventory.recordVerification(update));
    }

    private long rank(Map<String, Object> entry) {
        return ((Number) revisions.inventoryRank(revision(entry))).longValue();
    }

    private static Map<String, Object> revision(Map<String, Object> entry) {
        var revision = new LinkedHashMap<String, Object>();
        revision.put("version", entry.get("version"));
        revision.put("sparse", Integer.valueOf(2).equals(entry.get("schema_version")));
        revision.put("published_version", entry.get("published_version"));
        return revision;
    }

    private Map<String, Object> active(Path root, Map<String, Object> entry) throws IOException {
        var key = InventoryStorage.key(entry);
        var rows = (List<?>) queries.inventoryActive(Map.of("path", database(root),
                "scope", key.get(0), "day", key.get(1)));
        if (rows.isEmpty()) return null;
        String body = (String) ((Map<?, ?>) rows.get(0)).get("body");
        return mapper.readValue(body, new TypeReference<>() {});
    }

    private static Map<String, Object> stat(Path path) throws IOException {
        var attributes = Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!attributes.isRegularFile()) throw new IOException("Snapshot is not a regular file: " + path);
        return Map.of("size", attributes.size(), "mtime_ns", attributes.lastModifiedTime().to(TimeUnit.NANOSECONDS));
    }

    private static boolean matchesHash(Path path, Map<String, Object> entry) throws IOException {
        return Files.isRegularFile(path) && entry.get("size") instanceof Number size && Files.size(path) == size.longValue()
                && HexFormat.of().formatHex(FileOperations.digest(path)).equals(entry.get("sha256"));
    }

    public static Path immutable(Path root, Map<String, Object> entry) throws IOException {
        return LocalFileEvidence.checked(root, historyName(entry));
    }

    public static Path metadata(Path root, Map<String, Object> entry) throws IOException {
        return LocalFileEvidence.checked(root, historyName(entry) + ".btmeta");
    }

    public static Path visible(Path root, Map<String, Object> entry) throws IOException {
        return LocalFileEvidence.checked(root, canonicalName(entry));
    }

    /** Pure-string relative path helpers (zero filesystem syscalls on SMB mounts). */
    public static String relativeImmutable(Map<String, Object> entry) {
        return historyName(entry);
    }

    public static String relativeMetadata(Map<String, Object> entry) {
        return historyName(entry) + ".btmeta";
    }

    public static String relativeVisible(Map<String, Object> entry) {
        return canonicalName(entry);
    }

    private static String historyName(Map<String, Object> entry) {
        String file = canonicalName(entry);
        return ".state/history/" + identity(entry) + "/" + file.substring(file.lastIndexOf('/') + 1);
    }

    private static String canonicalName(Map<String, Object> entry) {
        String file = (String) entry.get("file");
        String scope = CatalogManifest.requireScope(entry);
        String canonical = "data/" + CatalogManifest.filePath(scope, entry.get("period"));
        if (!canonical.equals(file))
            throw new IllegalArgumentException("Invalid snapshot path");
        return file;
    }

    private static String identity(Map<String, Object> entry) {
        String id = EntryContract.storageId(entry);
        if (!EntryContract.isValidStorageIdentity(id))
            throw new IllegalArgumentException("Invalid immutable snapshot identity");
        return id;
    }

    private static Path journal(Path root, String name) throws IOException {
        if (name == null || !name.matches("[a-f0-9]{64}\\.json"))
            throw new IllegalArgumentException("Invalid publication journal name");
        return LocalFileEvidence.checked(root, ".state/commits/" + name);
    }

    private static String database(Path root) throws IOException {
        return LocalFileEvidence.checked(root, ".state/state/index.sqlite3").toString();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> entry(Object value) { return (Map<String, Object>) value; }
}
