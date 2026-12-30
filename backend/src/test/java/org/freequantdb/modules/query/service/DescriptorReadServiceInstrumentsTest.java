package org.freequantdb.modules.query.service;

import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageTypeParser;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DescriptorReadServiceInstrumentsTest {
    private static void writeDictParquet(Path target, List<String> instruments) throws Exception {
        var schema = MessageTypeParser.parseMessageType("""
                message row {
                  required binary instrument (STRING);
                  required double close;
                }
                """);
        var factory = new SimpleGroupFactory(schema);
        Files.createDirectories(target.getParent());
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(target))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
                .withDictionaryEncoding(true)
                .build()) {
            for (String code : instruments) {
                writer.write(factory.newGroup().append("instrument", code).append("close", 1.23));
            }
        }
    }

    @Test
    void extractsDictionarySymbolsCachesWith100nsToleranceAndInvalidatesOnChange(@TempDir Path root) throws Exception {
        String rel = "data/cn/etf/base/1m/2026/2026.parquet";
        Path file = root.resolve(rel);
        writeDictParquet(file, List.of("510300.SH", "159915.SZ", "510300.SH", "510500.SH", "159915.SZ"));
        Files.setLastModifiedTime(file, FileTime.from(Instant.ofEpochSecond(1_798_257_369L, 723_420_446L)));

        var service = new DescriptorReadService(null, null);
        // Direct dictionary extraction parity check.
        try (var reader = ParquetFileReader.open(
                new LocalInputFile(file), ParquetReadOptions.builder(new PlainParquetConfiguration()).build())) {
            var symbols = DescriptorReadService.extractDistinctInstruments(
                    reader, reader.getFileMetaData().getSchema(), "instrument");
            assertEquals(Set.of("159915.SZ", "510300.SH", "510500.SH"), symbols);
        }

        var stamp = LocalFileEvidence.stamp(file);
        long size = stamp.get(2).longValue();
        long ext4Mtime = stamp.get(3).longValue();
        long smbMtime = (ext4Mtime / 100L) * 100L; // 100 ns SMB3 truncation

        var payload = Map.<String, Object>of(
                "instrument", "instrument",
                "items", List.of(Map.of(
                        "file", rel,
                        "size", size,
                        "modified", ext4Mtime)));
        var first = service.executeDataSideInstruments(root, payload, 2, null);
        assertEquals(List.of("159915.SZ", "510300.SH", "510500.SH"), first.get("symbols"));
        assertEquals(1, first.get("scanned_files"));
        assertEquals(0, first.get("cache_hits"));

        // Repeat with SMB3-truncated mtime hits persistent cache without scanning Parquet.
        var cachedPayload = Map.<String, Object>of(
                "instrument", "instrument",
                "items", List.of(Map.of(
                        "file", rel,
                        "size", size,
                        "modified", smbMtime)));
        var second = service.executeDataSideInstruments(root, cachedPayload, 2, null);
        assertEquals(List.of("159915.SZ", "510300.SH", "510500.SH"), second.get("symbols"));
        assertEquals(0, second.get("scanned_files"));
        assertEquals(1, second.get("cache_hits"));
        assertTrue(Files.isDirectory(root.resolve(DescriptorReadService.INSTRUMENTS_CACHE)));

        // Replacing the file invalidates the cache and extracts the updated symbols.
        writeDictParquet(file, List.of("510300.SH", "588000.SH"));
        Files.setLastModifiedTime(file, FileTime.from(Instant.ofEpochSecond(1_798_257_370L, 123_456_789L)));
        var updatedStamp = LocalFileEvidence.stamp(file);
        var updatedPayload = Map.<String, Object>of(
                "instrument", "instrument",
                "items", List.of(Map.of(
                        "file", rel,
                        "size", updatedStamp.get(2).longValue(),
                        "modified", updatedStamp.get(3).longValue())));
        var third = service.executeDataSideInstruments(root, updatedPayload, 2, null);
        assertEquals(List.of("510300.SH", "588000.SH"), third.get("symbols"));
        assertEquals(1, third.get("scanned_files"));
        assertEquals(0, third.get("cache_hits"));
        assertEquals(0, third.get("incomplete_files"));

        // Missing sibling marks incomplete_files=1 while still returning and caching the healthy file.
        var partialPayload = Map.<String, Object>of(
                "instrument", "instrument",
                "items", List.of(
                        Map.of(
                                "file", rel,
                                "size", updatedStamp.get(2).longValue(),
                                "modified", updatedStamp.get(3).longValue()),
                        Map.of(
                                "file", "data/cn/etf/base/1m/2025/missing.parquet",
                                "size", 123L,
                                "modified", 123L)));
        var partial = service.executeDataSideInstruments(root, partialPayload, 2, null);
        assertEquals(List.of("510300.SH", "588000.SH"), partial.get("symbols"));
        assertEquals(0, partial.get("scanned_files"));
        assertEquals(1, partial.get("cache_hits"));
        assertEquals(1, partial.get("incomplete_files"));
    }
}
