package org.freequantdb.core.query;

import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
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
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

final class ParquetAccess {
    record Stamp(Object key, long size, FileTime modified, FileTime changed) {
        static Stamp read(Path path) throws IOException {
            if (path.getFileSystem().supportedFileAttributeViews().contains("unix")) {
                var values = Files.readAttributes(path, "unix:fileKey,size,lastModifiedTime,ctime");
                return new Stamp(values.get("fileKey"), (Long) values.get("size"),
                        (FileTime) values.get("lastModifiedTime"), (FileTime) values.get("ctime"));
            }
            var values = Files.readAttributes(path, BasicFileAttributes.class);
            return new Stamp(values.fileKey(), values.size(), values.lastModifiedTime(), values.creationTime());
        }
    }

    static ParquetReadOptions options() {
        return ParquetReadOptions.builder(new PlainParquetConfiguration())
                .withCodecFactory(new ParquetCompression()).build();
    }

    static List<Field> arrowSchema(FileMetaData meta) throws IOException {
        String raw = meta.getKeyValueMetaData().get("ARROW:schema");
        if (raw == null) return null;
        try (var stream = new ReadChannel(Channels.newChannel(new ByteArrayInputStream(Base64.getDecoder().decode(raw))))) {
            return MessageSerializer.deserializeSchema(stream).getFields();
        } catch (RuntimeException error) {
            throw new IOException("Invalid Arrow schema embedded in Parquet", error);
        }
    }

    static Map<String, Field> arrowFields(FileMetaData meta) throws IOException {
        var list = arrowSchema(meta);
        return list == null ? Map.of() : list.stream().collect(Collectors.toMap(Field::getName, f -> f));
    }

    static boolean stringKey(Type physical, Field arrow) {
        return physical.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.StringLogicalTypeAnnotation
                && (arrow == null || (arrow.getType() instanceof ArrowType.Utf8
                || arrow.getType() instanceof ArrowType.LargeUtf8) && arrow.getDictionary() == null);
    }

    static boolean timeKey(Type physical, Field arrow) {
        if (ParquetJson.date(physical)) return true;
        return physical.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation time
                && ParquetJson.zone(arrow, time) != null;
    }
}
