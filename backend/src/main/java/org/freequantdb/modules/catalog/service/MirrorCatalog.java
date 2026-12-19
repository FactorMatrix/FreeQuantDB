package org.freequantdb.modules.catalog.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.common.SdkOperation;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** File and HTTP transport for catalog mirrors, separate from catalog validation and commits. */
@Service
public class MirrorCatalog {
    public static final int MAX_CATALOG = 32 * 1024 * 1024;
    private final ObjectMapper cacheMapper;
    private final AsyncOperations jobs;
    private final ExecutorService reads = Executors.newFixedThreadPool(4);
    private final Map<String, CatalogArchive> archives = new ConcurrentHashMap<>();

    public MirrorCatalog(ObjectMapper mapper, AsyncOperations jobs) {
        this.jobs = jobs;
        cacheMapper = mapper.copy();
        cacheMapper.configure(JsonGenerator.Feature.AUTO_CLOSE_TARGET, false);
        cacheMapper.getFactory().setStreamReadConstraints(
                StreamReadConstraints.builder().maxStringLength(MAX_CATALOG * 2).build());
    }

    @SdkOperation("mirror.read")
    public CompletableFuture<Map<String,Object>> mirrorRead(Map<String, Object> args) {
        return mirrorCatalog(Step.READ, args);
    }

    @SdkOperation("mirror.read_many")
    public CompletableFuture<Map<String,Object>> readMany(Map<String, Object> args) {
        return mirrorCatalog(Step.READ_MANY, args);
    }

    @SdkOperation("mirror.archive_open")
    public CompletableFuture<Map<String,Object>> archiveOpen(Map<String, Object> args) {
        return mirrorCatalog(Step.ARCHIVE_OPEN, args);
    }

    @SdkOperation("mirror.archive_read")
    public CompletableFuture<Map<String,Object>> archiveRead(Map<String, Object> args) {
        return mirrorCatalog(Step.ARCHIVE_READ, args);
    }

    @SdkOperation("mirror.archive_read_many")
    public CompletableFuture<Map<String,Object>> archiveReadMany(Map<String, Object> args) {
        return mirrorCatalog(Step.ARCHIVE_READ_MANY, args);
    }

    @SdkOperation("mirror.archive_close")
    public CompletableFuture<Map<String,Object>> archiveClose(Map<String, Object> args) {
        return mirrorCatalog(Step.ARCHIVE_CLOSE, args);
    }

    private enum Step {
        READ, READ_MANY, ARCHIVE_OPEN, ARCHIVE_READ,
        ARCHIVE_READ_MANY, ARCHIVE_CLOSE
    }

    private CompletableFuture<Map<String,Object>> mirrorCatalog(Step operation, Map<String, Object> args) {
        return jobs.submit(reads, () -> {
            try {
                return switch (operation) {
                    case READ -> read(args);
                    case READ_MANY -> batch(args, null);
                    case ARCHIVE_OPEN -> openArchive(args);
                    case ARCHIVE_READ -> payload(archive(args).read(relative(args, true), optional(args)));
                    case ARCHIVE_READ_MANY -> batch(args, archive(args));
                    default -> {
                        try (var archive = archives.remove((String) args.get("id"))) {
                            yield Map.of("closed", true);
                        }
                    }
                };
            } catch (IOException error) {
                throw new UncheckedIOException(error.getMessage(), error);
            }
        });
    }

    @PreDestroy void close() {
        reads.shutdownNow();
        for (var archive : archives.values()) {
            try { archive.close(); }
            catch (IOException ignored) { }
        }
    }

    public Map<String, Object> read(Map<String, Object> args) throws IOException {
        String root = (String) args.get("root");
        boolean remote = Boolean.TRUE.equals(args.get("remote"));
        String relative = relative(args, remote);
        if (!remote) return payload(local(root, relative, optional(args)));

        URI uri;
        try {
            uri = URI.create(root + "/").resolve(new URI(null, null, relative, null));
        } catch (URISyntaxException error) {
            throw new IllegalArgumentException("Invalid mirror catalog URL", error);
        }
        Path cache = args.get("cache") instanceof String dir ? Path.of(dir).resolve(key(uri.toString())) : null;
        return remote(uri, cache, optional(args));
    }

    private Map<String, Object> batch(Map<String, Object> args, CatalogArchive archive) {
        if (!(args.get("paths") instanceof List<?> paths) || paths.isEmpty() || paths.size() > 128)
            throw new IllegalArgumentException("Expected up to 128 catalog paths");
        var contents = new ArrayList<byte[]>(paths.size());
        var item = new LinkedHashMap<>(args);
        long bytes = 0;
        for (Object path : paths) {
            item.put("relative", path);
            try {
                var result = archive == null ? read(item) : payload(archive.read(relative(item, true), optional(item)));
                if (result.containsKey("network_error") || result.containsKey("status"))
                    return Map.of("failure", result, "path", path);
                byte[] content = (byte[]) result.get("payload");
                contents.add(content);
                if (content != null && (bytes += content.length) >= MAX_CATALOG) break;
            } catch (IOException | RuntimeException error) {
                return Map.of("failure", Map.of("failed", String.valueOf(error.getMessage())), "path", String.valueOf(path));
            }
        }
        return Map.of("payloads", contents);
    }

    private Map<String, Object> openArchive(Map<String, Object> args) throws IOException {
        try {
            var source = CatalogArchive.open(URI.create((String) args.get("url")), (String) args.get("prefix"));
            String id = UUID.randomUUID().toString();
            archives.put(id, source);
            return Map.of("id", id);
        } catch (CatalogArchive.NetworkFailure error) {
            return Map.of("network_error", String.valueOf(error.getMessage()));
        }
    }

    private CatalogArchive archive(Map<String, Object> args) {
        var archive = archives.get((String) args.get("id"));
        if (archive == null) throw new IllegalArgumentException("Unknown GitHub archive");
        return archive;
    }

    private static boolean optional(Map<String, Object> args) {
        return Boolean.TRUE.equals(args.get("optional"));
    }

    private static String relative(Map<String, Object> args, boolean remote) {
        if (!(args.get("relative") instanceof String path) || path.isEmpty() || path.contains("\\") || path.contains(":"))
            throw new IllegalArgumentException("Unsafe relative path: " + args.get("relative"));
        for (String part : path.split("/", -1)) {
            if (part.isEmpty() || part.equals(".") || part.equals(".."))
                throw new IllegalArgumentException("Unsafe relative path: " + path);
        }
        if (remote && (path.contains("%") || path.contains("?") || path.contains("#")))
            throw new IllegalArgumentException("URL escapes, queries and fragments are forbidden in catalog object paths");
        return path;
    }

    private static byte[] local(String base, String relative, boolean optional) throws IOException {
        try {
            var root = Path.of(base).toRealPath();
            var path = root.resolve(relative).toRealPath();
            if (!path.startsWith(root)) throw new IllegalArgumentException("Path escapes data root: " + relative);
            try (var input = Files.newInputStream(path)) { return limited(input); }
        } catch (NoSuchFileException missing) {
            if (optional) return null;
            throw missing;
        }
    }

    private Map<String, Object> remote(URI uri, Path cache, boolean optional) throws IOException {
        var saved = cached(cache);
        Map<String, String> headers = Map.of();
        if (saved != null) {
            if (saved.etag() != null) headers = Map.of("If-None-Match", saved.etag());
            else if (saved.modified() != null) headers = Map.of("If-Modified-Since", saved.modified());
        }

        byte[] content;
        String etag, modified;
        try (var response = MirrorHttp.get(uri, headers)) {
            if (optional && response.code() == 404) return Map.of();
            if (response.code() == 304 && saved != null) {
                response.finishNotModified();
                return payload(saved.body());
            }
            if (!response.successful())
                return Map.of("status", response.code());
            try (var stream = response.stream()) {
                content = limited(stream);
                response.consumed(content.length);
            }
            etag = response.header("ETag");
            modified = response.header("Last-Modified");
        } catch (IOException network) {
            return Map.of("network_error", String.valueOf(network.getMessage()));
        }

        if (cache != null && (etag != null || modified != null)) {
            var record = new LinkedHashMap<String, Object>();
            if (etag != null) record.put("etag", etag);
            if (modified != null) record.put("last-modified", modified);
            record.put("payload", content);
            FileOperations.writeAtomic(cache, false, output -> cacheMapper.writeValue(output, record));
        }
        return payload(content);
    }

    private record Cached(String etag, String modified, byte[] body) {}

    private Cached cached(Path file) {
        if (file == null) return null;
        try {
            if (Files.size(file) > 2L * MAX_CATALOG) return null;
            var data = cacheMapper.readTree(file.toFile());
            if (data == null || !data.path("payload").isTextual()) return null;
            byte[] body = Base64.getDecoder().decode(data.path("payload").asText());
            if (body.length > MAX_CATALOG) return null;
            return new Cached(header(data.path("etag").textValue()), header(data.path("last-modified").textValue()), body);
        } catch (IOException | IllegalArgumentException error) {
            return null;
        }
    }

    private static String header(String value) {
        if (value == null || value.length() > 16_384 || value.chars().anyMatch(c -> c < 32 && c != '\t' || c == 127)) return null;
        return value;
    }

    private static String key(String url) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(url.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException(error);
        }
    }

    private static byte[] limited(InputStream input) throws IOException {
        byte[] data = input.readNBytes(MAX_CATALOG + 1);
        if (data.length > MAX_CATALOG) throw new IllegalArgumentException("Catalog object exceeds size limit");
        return data;
    }

    private static Map<String, Object> payload(byte[] data) {
        return data == null ? Map.of() : Map.of("payload", data);
    }
}
