package org.freequantdb.infrastructure.parquet;

import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.hadoop.metadata.FileMetaData;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.Type;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public final class ParquetAccess {
    private static final long FOOTER_AGE_NANOS = Duration.ofSeconds(20).toNanos();
    private static final LinkedHashMap<Stamp, Footer> FOOTERS = new LinkedHashMap<>(16, .75f, true);

    private static final Map<String,List<Field>> SCHEMAS = new LinkedHashMap<>(16, .75f, true);

    private record Footer(ParquetMetadata metadata, long addedAt) {}

    private static ParquetMetadata cached(Stamp stamp) {
        synchronized (FOOTERS) {
            var cached = FOOTERS.get(stamp);
            if (cached == null) return null;
            if (System.nanoTime() - cached.addedAt() <= FOOTER_AGE_NANOS) return cached.metadata();
            FOOTERS.remove(stamp);
            return null;
        }
    }

    public static ParquetMetadata footer(Path path) throws IOException {
        var stamp = Stamp.read(path);
        var cached = cached(stamp);
        if (cached != null) return cached;
        try (var reader = open(new LocalInputFile(path), stamp, null)) { return reader.getFooter(); }
    }

    public static ParquetFileReader open(Path path) throws IOException {
        return open(new LocalInputFile(path), Stamp.read(path), null);
    }

    public static ParquetFileReader open(LocalInputFile input, Stamp stamp, SeekableInputStream stream) throws IOException {
        var cached = cached(stamp);
        if (cached == null) {
            var opened = stream == null ? ParquetFileReader.open(input, options())
                    : ParquetFileReader.open(input, options(), stream);
            if (stamp.key() != null && opened.getRowGroups().size() < 2048) {
                synchronized (FOOTERS) {
                    FOOTERS.put(stamp, new Footer(opened.getFooter(), System.nanoTime()));
                    if (FOOTERS.size() > 256) FOOTERS.remove(FOOTERS.keySet().iterator().next());
                }
            }
            return opened;
        }
        var file = stream == null ? input.newStream() : stream;
        try { return ParquetFileReader.open(input, cached, options(), file); }
        catch (IOException | RuntimeException error) {
            if (stream == null) {
                try { file.close(); }
                catch (IOException cleanup) { error.addSuppressed(cleanup); }
            }
            throw error;
        }
    }

    public record Stamp(Object key, long size, FileTime modified, FileTime changed) {
        public static Stamp read(Path path) throws IOException {
            if (path.getFileSystem().supportedFileAttributeViews().contains("unix")) {
                var values = Files.readAttributes(path, "unix:fileKey,size,lastModifiedTime,ctime");
                return new Stamp(values.get("fileKey"), (Long) values.get("size"),
                        (FileTime) values.get("lastModifiedTime"), (FileTime) values.get("ctime"));
            }
            var values = Files.readAttributes(path, BasicFileAttributes.class);
            return new Stamp(values.fileKey(), values.size(), values.lastModifiedTime(), values.creationTime());
        }

        /** Ignore ctime-only changes caused by hardlink/unlink on immutable files. */
        public boolean sameContent(Stamp other) {
            return other != null
                    && size == other.size
                    && java.util.Objects.equals(key, other.key)
                    && java.util.Objects.equals(modified, other.modified);
        }
    }

    static ParquetReadOptions options() {
        return ParquetReadOptions.builder(new PlainParquetConfiguration())
                .withCodecFactory(new ParquetCompression()).build();
    }

    public static List<Field> arrowSchema(FileMetaData meta) throws IOException {
        String raw = meta.getKeyValueMetaData().get("ARROW:schema");
        if (raw == null) return null;
        synchronized (SCHEMAS) {
            var cached = SCHEMAS.get(raw);
            if (cached != null) return cached;
        }
        try (var stream = new ReadChannel(Channels.newChannel(new ByteArrayInputStream(Base64.getDecoder().decode(raw))))) {
            var fields = List.copyOf(MessageSerializer.deserializeSchema(stream).getFields());
            if (raw.length() <= 65536) synchronized (SCHEMAS) {
                SCHEMAS.put(raw, fields);
                if (SCHEMAS.size() > 128) SCHEMAS.remove(SCHEMAS.keySet().iterator().next());
            }
            return fields;
        } catch (RuntimeException error) {
            throw new IOException("Invalid Arrow schema embedded in Parquet", error);
        }
    }

    public static Map<String, Field> arrowFields(FileMetaData meta) throws IOException {
        var list = arrowSchema(meta);
        return list == null ? Map.of() : list.stream().collect(Collectors.toMap(Field::getName, f -> f));
    }

    public static boolean stringKey(Type physical, Field arrow) {
        return physical.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.StringLogicalTypeAnnotation
                && (arrow == null || (arrow.getType() instanceof ArrowType.Utf8
                || arrow.getType() instanceof ArrowType.LargeUtf8) && arrow.getDictionary() == null);
    }

    public static boolean timeKey(Type physical, Field arrow) {
        if (ParquetJson.date(physical)) return true;
        return physical.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation time
                && ParquetJson.zone(arrow, time) != null;
    }
}
