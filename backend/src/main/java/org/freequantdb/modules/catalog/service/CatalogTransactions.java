package org.freequantdb.modules.catalog.service;

import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.sqlite.RootFileLock;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/** Publish one validated catalog change set under the caller's data-root catalog lock. */
@Service
public class CatalogTransactions {
    private static final int MAX_OBJECT = 32 * 1024 * 1024;
    private final ObjectMapper mapper;
    public CatalogTransactions(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public RootFileLock lock(Path root) throws IOException {
        Path path = LocalFileEvidence.checked(root, ".state/catalog/lock");
        Files.createDirectories(path.getParent());
        RootFileLock held = RootFileLock.acquire(path);
        try {
            recover(root, LocalFileEvidence.checked(root, ".state/catalog/transaction.json"),
                    LocalFileEvidence.checked(root, ".state/catalog/sync.json"));
            return held;
        } catch (IOException | RuntimeException error) {
            try { held.close(); } catch (IOException close) { error.addSuppressed(close); }
            throw error;
        }
    }

    /** All bytes are validated by the caller before starting the recoverable catalog transaction. */
    public void apply(Path root, Map<String, ?> contents, Map<String, Object> records) throws IOException {
        apply(root, contents, records, 0, null);
    }

    public void apply(
            Path root,
            Map<String, ?> contents,
            Map<String, Object> records,
            int skipped,
            Consumer<Map<String, Object>> onProgress) throws IOException {
        if (contents.isEmpty() && records == null) return;
        Path state = LocalFileEvidence.checked(root, ".state/catalog");
        Files.createDirectories(state);
        Path upload = Files.createTempFile(state, "upload-", ".bin");
        try {
            var extents = new ArrayList<List<Object>>();
            try (var stream = Files.newOutputStream(upload)) {
                long offset = 0;
                for (var entry : contents.entrySet()) {
                    Object item = entry.getValue();
                    long size = -1;
                    if (item instanceof Path source) size = Files.copy(source, stream);
                    else if (item instanceof byte[] bytes) { stream.write(bytes); size = bytes.length; }
                    else if (item != null) throw new IOException("Invalid catalog staging source");
                    if (size > MAX_OBJECT) throw new IOException("Catalog descriptor exceeds the supported size");
                    extents.add(List.of(entry.getKey(), offset, size));
                    offset += Math.max(0, size);
                }
            }
            var args = new java.util.HashMap<String, Object>();
            args.put("changes", extents);
            args.put("records", records);
            args.put("upload", upload.getFileName().toString());
            commit(root, LocalFileEvidence.checked(root, ".state/catalog/transaction.json"),
                    LocalFileEvidence.checked(root, ".state/catalog/sync.json"), args, skipped, onProgress);
        } finally {
            Files.deleteIfExists(upload);
        }
    }

    /**
     * Unified data-side handler for {@code catalog.apply_batch}, executed verbatim in local mode
     * and inside {@code DataLocalWorker} over SSH. Runs the exact same recoverable journal commit
     * on the data host with zero SMB small-file I/O.
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> executeDataSideApply(
            Path root,
            Map<String, Object> payload,
            int ioConcurrency,
            Consumer<Map<String, Object>> onProgress) throws IOException {
        Path realRoot = root.toRealPath();
        recoverIfNeeded(realRoot);
        var contents = new LinkedHashMap<String, Object>();
        if (payload.get("writes") instanceof Map<?, ?> rawWrites) {
            for (var entry : rawWrites.entrySet()) {
                String relative = String.valueOf(entry.getKey());
                byte[] bytes = Base64.getDecoder().decode(String.valueOf(entry.getValue()));
                contents.put(relative, bytes);
            }
        }
        if (payload.get("deletes") instanceof List<?> rawDeletes) {
            for (Object item : rawDeletes) {
                contents.put(String.valueOf(item), null);
            }
        }
        Map<String, Object> records = payload.get("records") instanceof Map<?, ?> rawRecords
                ? (Map<String, Object>) rawRecords : null;
        int skipped = payload.get("skipped") instanceof Number n ? n.intValue() : 0;
        apply(realRoot, contents, records, skipped, onProgress);
        int written = payload.get("writes") instanceof Map<?, ?> w ? w.size() : 0;
        int deleted = payload.get("deletes") instanceof List<?> d ? d.size() : 0;
        return Map.of("written", written, "deleted", deleted, "skipped", skipped, "records_written", records != null);
    }

    /** Recover an interrupted catalog transaction journal on the given root if present. */
    public void recoverIfNeeded(Path root) throws IOException {
        recover(root, LocalFileEvidence.checked(root, ".state/catalog/transaction.json"),
                LocalFileEvidence.checked(root, ".state/catalog/sync.json"));
    }

    private record Change(String relative, Path target, long offset, int size) {}

    private void commit(
            Path root,
            Path journal,
            Path sync,
            Map<String, Object> args,
            int skipped,
            Consumer<Map<String, Object>> onProgress) throws IOException {
        if (Files.exists(journal, LinkOption.NOFOLLOW_LINKS)) throw new IOException("Catalog journal requires recovery");
        String filename = (String) args.get("upload");
        if (filename == null || !filename.matches("upload-[a-zA-Z0-9_]+\\.bin"))
            throw new IllegalArgumentException("Invalid catalog staging filename");
        Path upload = LocalFileEvidence.checked(root, ".state/catalog/" + filename);
        Object records = args.get("records");
        var changes = new ArrayList<Change>();
        var names = new LinkedHashSet<String>();
        try (var source = FileChannel.open(upload)) {
            long sourceSize = source.size();
            for (Object raw : (List<?>) args.get("changes")) {
                var item = (List<?>) raw;
                String relative = (String) item.get(0);
                long offset = ((Number) item.get(1)).longValue();
                int size = ((Number) item.get(2)).intValue();
                if (!names.add(relative) || offset < 0 || size < -1 || size > MAX_OBJECT
                        || offset > sourceSize - Math.max(size, 0))
                    throw new IllegalArgumentException("Invalid catalog staging extent for " + relative);
                changes.add(new Change(relative, target(root, relative), offset, size));
            }
            FileOperations.writeAtomic(journal, true, output -> {
                try (JsonGenerator json = mapper.getFactory().createGenerator(output).disable(JsonGenerator.Feature.AUTO_CLOSE_TARGET)) {
                    json.writeStartObject();
                    json.writeObjectFieldStart("files");
                    for (Change change : changes) backup(json, change.relative(), change.target());
                    json.writeEndObject();
                    json.writeBooleanField("restore_sync", records != null);
                    if (records != null) backup(json, "sync", sync);
                    else json.writeNullField("sync");
                    json.writeEndObject();
                }
            });
            try {
                ByteBuffer buffer = ByteBuffer.allocate(64 * 1024);
                int total = changes.size();
                int updated = 0;
                int deleted = 0;
                long lastEmit = 0L;
                for (int i = 0; i < total; i++) {
                    Change change = changes.get(i);
                    if (change.size() == -1) {
                        Files.deleteIfExists(change.target());
                        deleted++;
                    } else {
                        FileOperations.writeAtomic(change.target(), false, output -> copy(source, change, buffer, output));
                        updated++;
                    }
                    if (onProgress != null) {
                        long now = System.nanoTime();
                        if (i == 0 || i + 1 == total || now - lastEmit >= 200_000_000L) {
                            lastEmit = now;
                            onProgress.accept(Map.of(
                                    "phase", "applying",
                                    "done", i + 1,
                                    "total", total,
                                    "updated", updated,
                                    "deleted", deleted,
                                    "skipped", skipped,
                                    "detail", change.relative()));
                        }
                    }
                }
                if (records != null) {
                    if (onProgress != null && total == 0) {
                        onProgress.accept(Map.of(
                                "phase", "applying",
                                "done", 1,
                                "total", 1,
                                "updated", 0,
                                "deleted", 0,
                                "skipped", skipped,
                                "detail", ".state/catalog/sync.json"));
                    }
                    FileOperations.writeAtomic(sync, false,
                            output -> mapper.writer().without(JsonGenerator.Feature.AUTO_CLOSE_TARGET).writeValue(output, Map.of("files", records)));
                }
                Files.delete(journal);
            } catch (IOException | RuntimeException error) {
                try { recover(root, journal, sync); }
                catch (IOException | RuntimeException failure) { error.addSuppressed(failure); }
                throw error;
            }
        }
    }

    private static void copy(FileChannel source, Change change, ByteBuffer buffer, OutputStream output) throws IOException {
        source.position(change.offset());
        int remaining = change.size();
        while (remaining > 0) {
            buffer.clear().limit(Math.min(remaining, buffer.capacity()));
            int length = source.read(buffer);
            if (length < 0) throw new EOFException("Catalog staging file is incomplete");
            output.write(buffer.array(), 0, length);
            remaining -= length;
        }
    }

    private static void backup(JsonGenerator json, String key, Path file) throws IOException {
        json.writeFieldName(key);
        if (!Files.exists(file, LinkOption.NOFOLLOW_LINKS)) {
            json.writeNull();
            return;
        }
        long size = Files.size(file);
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) || size > MAX_OBJECT)
            throw new IOException("Invalid catalog object " + key);
        try (var input = Files.newInputStream(file)) {
            json.writeBinary(input, (int) size);
        }
    }

    private void recover(Path root, Path journal, Path sync) throws IOException {
        if (!Files.exists(journal, LinkOption.NOFOLLOW_LINKS)) return;
        try (var json = mapper.getFactory().createParser(journal.toFile())) {
            if (json.nextToken() != JsonToken.START_OBJECT) throw new IOException("Invalid catalog journal");
            boolean restoreSync = false;
            byte[] syncContents = null;
            while (json.nextToken() == JsonToken.FIELD_NAME) {
                String key = json.currentName();
                json.nextToken();
                switch (key) {
                    case "files" -> restoreFiles(root, json);
                    case "restore_sync" -> restoreSync = json.getBooleanValue();
                    case "sync" -> syncContents = json.currentToken() == JsonToken.VALUE_NULL ? null : json.getBinaryValue();
                    default -> throw new IOException("Invalid catalog journal field: " + key);
                }
            }
            if (json.currentToken() != JsonToken.END_OBJECT) throw new IOException("Incomplete catalog journal");
            if (restoreSync) {
                if (syncContents == null) Files.deleteIfExists(sync);
                else FileOperations.writeAtomic(sync, syncContents, false);
            }
        }
        Files.delete(journal);
    }

    private static void restoreFiles(Path root, JsonParser json) throws IOException {
        if (json.currentToken() != JsonToken.START_OBJECT) throw new IOException("Invalid catalog recovery files");
        while (json.nextToken() == JsonToken.FIELD_NAME) {
            Path file = target(root, json.currentName());
            if (json.nextToken() == JsonToken.VALUE_NULL) Files.deleteIfExists(file);
            else FileOperations.writeAtomic(file, false, output -> json.readBinaryValue(output));
        }
        if (json.currentToken() != JsonToken.END_OBJECT) throw new IOException("Incomplete catalog recovery files");
    }

    private static Path target(Path root, String relative) throws IOException {
        if (!(relative.equals("README.md") || relative.endsWith(".json")))
            throw new IllegalArgumentException("Invalid catalog object " + relative);
        return LocalFileEvidence.checked(root, "catalog/" + relative);
    }
}
