package org.freequantdb.modules.download.service;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.sqlite.SnapshotFiles;
import org.freequantdb.infrastructure.torrent.TorrentValidation;
import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.storage.model.LocalFileEvidence;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;
import org.freequantdb.modules.storage.repository.InventoryStorage;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.util.Set;

/** Prepare private native download storage without rewriting partial or installed data. */
@Service
public class TransferStaging implements ManagementDomain {
    private final AsyncOperations jobs;
    private final InventoryQueryStorage inventory;
    private final ObjectMapper mapper;

    public TransferStaging(AsyncOperations jobs, InventoryQueryStorage inventory, ObjectMapper mapper) {
        this.jobs = jobs;
        this.inventory = inventory;
        this.mapper = mapper;
    }

    @Override public Set<String> operations() {
        return Set.of("transfer.prepare");
    }

    @Override public Object handle(String operation, Map<String, Object> args) {
        Path root = Path.of((String) args.get("root")).toAbsolutePath().normalize();
        return jobs.submit(() -> {
            try {
                Map<String, Object> entry = mapper.convertValue(args.get("entry"), new TypeReference<>() {});
                return prepare(root, entry);
            } catch (IOException error) {
                throw new UncheckedIOException("Download staging files are unavailable: " + error.getMessage(), error);
            }
        });
    }

    public Map<String, Object> prepare(Path root, Map<String, Object> entry) throws IOException {
        Path cached = SnapshotFiles.metadata(root, entry);
        Path immutable = SnapshotFiles.immutable(root, entry);
        String identity = (String) entry.get("info_hash");
        String name = immutable.getFileName().toString();
        if (Files.exists(cached, LinkOption.NOFOLLOW_LINKS)) {
            if (!Files.isRegularFile(cached, LinkOption.NOFOLLOW_LINKS))
                throw new IOException("Cached torrent metadata is not a regular file");
            TorrentValidation.checkCached(cached, identity, name, entry.get("size"));
        }
        String relative = ".state/staging/" + identity;
        Path save = LocalFileEvidence.checked(root, relative);
        Files.createDirectories(save);
        Path candidate = LocalFileEvidence.checked(root, relative + "/" + name);
        if (Files.exists(candidate, LinkOption.NOFOLLOW_LINKS)) {
            if (!Files.isRegularFile(candidate, LinkOption.NOFOLLOW_LINKS))
                throw new IOException("Download staging payload is not a regular file");
            return Map.of("save_path", save.toString(), "copied", false);
        }
        Path database = LocalFileEvidence.checked(root, ".state/state/index.sqlite3");
        Object active = Files.isRegularFile(database)
                ? inventory.handle("inventory.active_hash", Map.of("path", database.toString(), "key", InventoryStorage.key(entry)))
                : null;
        Path source = identity.equals(active) ? SnapshotFiles.visible(root, entry) : immutable;
        boolean copied = Files.isRegularFile(source, LinkOption.NOFOLLOW_LINKS) && copyDetached(source, candidate);
        return Map.of("save_path", save.toString(), "copied", copied);
    }

    private static boolean copyDetached(Path source, Path target) throws IOException {
        var before = LocalFileEvidence.stamp(source);
        if (before == null) return false;
        try {
            // Files.copy without REPLACE_EXISTING owns a distinct file and never overwrites resumed pieces.
            Files.copy(source, target, StandardCopyOption.COPY_ATTRIBUTES, LinkOption.NOFOLLOW_LINKS);
        } catch (FileAlreadyExistsException pending) {
            return false;
        }
        var after = LocalFileEvidence.stamp(source);
        var copy = LocalFileEvidence.stamp(target);
        if (!before.equals(after) || copy == null || before.get(2).longValue() != copy.get(2).longValue())
            throw new IOException("Source changed while copying local download pieces");
        // Opening writable storage also catches unusable permissions before starting the native torrent.
        try (var output = FileChannel.open(target, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
            output.force(true);
        }
        return true;
    }
}
