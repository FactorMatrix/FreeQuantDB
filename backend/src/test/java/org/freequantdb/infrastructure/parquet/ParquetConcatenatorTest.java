package org.freequantdb.infrastructure.parquet;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.metainfo.TorrentJobs;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ParquetConcatenatorTest {
    private static final MessageType DAILY_SCHEMA = MessageTypeParser.parseMessageType("""
            message market {
              optional binary instrument (STRING);
              optional int32 trading_date (DATE);
              optional double close;
            }
            """);

    private static final MessageType MINUTE_SCHEMA = MessageTypeParser.parseMessageType("""
            message minute_bar {
              optional binary instrument (STRING);
              optional int64 datetime (TIMESTAMP(MICROS,true));
              optional double close;
            }
            """);

    @TempDir
    Path temp;

    @Test
    void yearFromDaysMatchesYearFromMonthsAndMixedMonthsDaysByteForByte() throws Exception {
        Path d1 = writeDaily(temp.resolve("20260105.parquet"), "2026-01-05", 10.5);
        Path d2 = writeDaily(temp.resolve("20260106.parquet"), "2026-01-06", 11.2);
        Path d3 = writeDaily(temp.resolve("20260202.parquet"), "2026-02-02", 12.1);
        Path d4 = writeDaily(temp.resolve("20260203.parquet"), "2026-02-03", 12.8);

        Path m1 = temp.resolve("202601.parquet");
        Path m2 = temp.resolve("202602.parquet");
        var rM1 = ParquetConcatenator.concatenate(List.of(d1, d2), m1);
        var rM2 = ParquetConcatenator.concatenate(List.of(d3, d4), m2);
        assertEquals(4L, rM1.rows());
        assertEquals(2, rM1.rowGroups());
        assertEquals(4L, rM2.rows());

        Path yearFromDays = temp.resolve("year_days.parquet");
        Path yearFromMonths = temp.resolve("year_months.parquet");
        Path yearMixed = temp.resolve("year_mixed.parquet");

        var rDays = ParquetConcatenator.concatenate(List.of(d1, d2, d3, d4), yearFromDays);
        var rMonths = ParquetConcatenator.concatenate(List.of(m1, m2), yearFromMonths);
        var rMixed = ParquetConcatenator.concatenate(List.of(m1, d3, d4), yearMixed);

        // Byte-for-byte identity and SHA-256 identity across all 3 paths.
        assertEquals(rDays.sha256(), rMonths.sha256());
        assertEquals(rDays.sha256(), rMixed.sha256());
        assertEquals(rDays.sizeBytes(), rMonths.sizeBytes());
        assertEquals(rDays.sizeBytes(), rMixed.sizeBytes());
        assertEquals(-1L, Files.mismatch(yearFromDays, yearFromMonths));
        assertEquals(-1L, Files.mismatch(yearFromDays, yearMixed));

        // Streaming SHA-256 matches independent disk digest.
        String diskSha = HexFormat.of().formatHex(FileOperations.digest(yearFromDays));
        assertEquals(diskSha, rDays.sha256());

        // BitTorrent v1 info_hash matches when given identical canonical filename.
        Path namedA = temp.resolve("a/2026.parquet");
        Path namedB = temp.resolve("b/2026.parquet");
        Path namedC = temp.resolve("c/2026.parquet");
        Files.createDirectories(namedA.getParent());
        Files.createDirectories(namedB.getParent());
        Files.createDirectories(namedC.getParent());
        Files.copy(yearFromDays, namedA);
        Files.copy(yearFromMonths, namedB);
        Files.copy(yearMixed, namedC);

        var tA = TorrentJobs.create(namedA, 262_144, "FreeQuantDB");
        var tB = TorrentJobs.create(namedB, 262_144, "FreeQuantDB");
        var tC = TorrentJobs.create(namedC, 262_144, "FreeQuantDB");
        assertEquals(tA.identity(), tB.identity());
        assertEquals(tA.identity(), tC.identity());
        assertTrue(TorrentJobs.verify(namedB, tA.bytes()));
    }

    @Test
    void mergesMinuteTradingDayRowGroupsDeterministicallyAndAssociatively() throws Exception {
        Path d1 = writeMinute(temp.resolve("20260105.parquet"), "2026-01-05", 1_767_576_600_000_000L);
        Path d2 = writeMinute(temp.resolve("20260106.parquet"), "2026-01-06", 1_767_663_000_000_000L);
        Path d3 = writeMinute(temp.resolve("20260202.parquet"), "2026-02-02", 1_769_995_800_000_000L);

        Path m1 = temp.resolve("202601.parquet");
        ParquetConcatenator.concatenate(List.of(d1, d2), m1);

        Path yearFromDays = temp.resolve("min_year_days.parquet");
        Path yearMixed = temp.resolve("min_year_mixed.parquet");
        var rDays = ParquetConcatenator.concatenate(List.of(d1, d2, d3), yearFromDays);
        var rMixed = ParquetConcatenator.concatenate(List.of(m1, d3), yearMixed);

        assertEquals(rDays.sha256(), rMixed.sha256());
        assertEquals(-1L, Files.mismatch(yearFromDays, yearMixed));

        var footer = ParquetAccess.footer(yearFromDays);
        String rawIdx = footer.getFileMetaData().getKeyValueMetaData().get(ParquetConcatenator.MINUTE_DAY_INDEX_KEY);
        assertEquals("[[\"2026-01-05\",[0]],[\"2026-01-06\",[1]],[\"2026-02-02\",[2]]]", rawIdx);
        assertEquals(
                Map.of("2026-01-05", 2L, "2026-01-06", 2L, "2026-02-02", 2L),
                ParquetConcatenator.minuteIndexDayRows(footer));
    }

    @Test
    void rejectsSchemaMismatchInconsistentMetadataAndOverlappingMinuteDays() throws Exception {
        Path d1 = writeDaily(temp.resolve("d1.parquet"), "2026-01-05", 10.0);
        Path m1 = writeMinute(temp.resolve("m1.parquet"), "2026-01-05", 1_767_576_600_000_000L);
        Path m1Dup = writeMinute(temp.resolve("m1_dup.parquet"), "2026-01-05", 1_767_576_660_000_000L);
        Path mNoIdx = writeMinuteWithoutIndex(temp.resolve("m_noidx.parquet"), 1_767_663_000_000_000L);

        Path out = temp.resolve("bad.parquet");
        assertThrows(IllegalArgumentException.class, () -> ParquetConcatenator.concatenate(List.of(), out));
        assertThrows(IllegalArgumentException.class, () -> ParquetConcatenator.concatenate(List.of(d1, m1), out));
        assertThrows(IllegalArgumentException.class, () -> ParquetConcatenator.concatenate(List.of(m1, m1Dup), out));
        assertThrows(IllegalArgumentException.class, () -> ParquetConcatenator.concatenate(List.of(m1, mNoIdx), out));
        assertFalse(Files.exists(out), "Failed concatenation must not leave partial output");
    }

    @Test
    void concatenatesRealOfficialDailyAndMinutePackagesAssociativelyWhenPresent() throws Exception {
        Path prodData = Path.of("/home/quant/colorful-data/FreeQuantDB-production/data");
        if (!Files.isDirectory(prodData)) return;

        // 1. Real cn/stock/base/1d daily files (2026/12)
        Path stock1dDec = prodData.resolve("cn/stock/base/1d/2026/12");
        if (Files.isDirectory(stock1dDec)) {
            List<Path> days = listParquets(stock1dDec, 4);
            if (days.size() == 4) {
                Path p1 = temp.resolve("real_1d_part1.parquet");
                Path p2 = temp.resolve("real_1d_part2.parquet");
                ParquetConcatenator.concatenate(days.subList(0, 2), p1);
                ParquetConcatenator.concatenate(days.subList(2, 4), p2);

                Path fullA = temp.resolve("real_1d_all_days.parquet");
                Path fullB = temp.resolve("real_1d_from_parts.parquet");
                Path fullC = temp.resolve("real_1d_mixed.parquet");
                var rA = ParquetConcatenator.concatenate(days, fullA);
                var rB = ParquetConcatenator.concatenate(List.of(p1, p2), fullB);
                var rC = ParquetConcatenator.concatenate(List.of(p1, days.get(2), days.get(3)), fullC);
                assertEquals(rA.sha256(), rB.sha256());
                assertEquals(rA.sha256(), rC.sha256());
                assertEquals(-1L, Files.mismatch(fullA, fullB));
                assertEquals(-1L, Files.mismatch(fullA, fullC));
            }
        }

        // 2. Real cn/stock/base/1m daily files (2026/12) with fqdb.trading_day_row_groups.v1
        Path stock1mDec = prodData.resolve("cn/stock/base/1m/2026/12");
        if (Files.isDirectory(stock1mDec)) {
            List<Path> days = listParquets(stock1mDec, 3);
            if (days.size() == 3) {
                Path p1 = temp.resolve("real_1m_part1.parquet");
                ParquetConcatenator.concatenate(days.subList(0, 2), p1);

                Path fullA = temp.resolve("real_1m_all_days.parquet");
                Path fullB = temp.resolve("real_1m_mixed.parquet");
                var rA = ParquetConcatenator.concatenate(days, fullA);
                var rB = ParquetConcatenator.concatenate(List.of(p1, days.get(2)), fullB);
                assertEquals(rA.sha256(), rB.sha256());
                assertEquals(-1L, Files.mismatch(fullA, fullB));
                var dayRows = ParquetConcatenator.minuteIndexDayRows(ParquetAccess.footer(fullA));
                assertNotNull(dayRows);
                assertEquals(3, dayRows.size());
                assertEquals(rA.rows(), dayRows.values().stream().mapToLong(Long::longValue).sum());
            }
        }
    }

    private static List<Path> listParquets(Path dir, int limit) throws IOException {
        try (var stream = Files.list(dir)) {
            return stream.filter(p -> p.getFileName().toString().endsWith(".parquet"))
                    .sorted()
                    .limit(limit)
                    .toList();
        }
    }

    private static Path writeDaily(Path path, String isoDate, double close) throws IOException {
        int epochDay = (int) LocalDate.parse(isoDate).toEpochDay();
        try (var writer = ExampleParquetWriter.builder(new LocalOutputFile(path))
                .withConf(new PlainParquetConfiguration())
                .withType(DAILY_SCHEMA)
                .build()) {
            var r1 = new SimpleGroup(DAILY_SCHEMA);
            r1.add("instrument", "000001.XSHE");
            r1.add("trading_date", epochDay);
            r1.add("close", close);
            writer.write(r1);
            var r2 = new SimpleGroup(DAILY_SCHEMA);
            r2.add("instrument", "600000.XSHG");
            r2.add("trading_date", epochDay);
            r2.add("close", close + 1.0);
            writer.write(r2);
        }
        return path;
    }

    private static Path writeMinute(Path path, String isoDate, long micros) throws IOException {
        try (var writer = ExampleParquetWriter.builder(new LocalOutputFile(path))
                .withConf(new PlainParquetConfiguration())
                .withType(MINUTE_SCHEMA)
                .withExtraMetaData(Map.of(
                        ParquetConcatenator.MINUTE_DAY_INDEX_KEY,
                        "[[\"" + isoDate + "\",[0]]]"))
                .build()) {
            for (int i = 0; i < 2; i++) {
                var r = new SimpleGroup(MINUTE_SCHEMA);
                r.add("instrument", "000001.XSHE");
                r.add("datetime", micros + i * 60_000_000L);
                r.add("close", 10.0 + i);
                writer.write(r);
            }
        }
        return path;
    }

    private static Path writeMinuteWithoutIndex(Path path, long micros) throws IOException {
        try (var writer = ExampleParquetWriter.builder(new LocalOutputFile(path))
                .withConf(new PlainParquetConfiguration())
                .withType(MINUTE_SCHEMA)
                .build()) {
            var r = new SimpleGroup(MINUTE_SCHEMA);
            r.add("instrument", "000001.XSHE");
            r.add("datetime", micros);
            r.add("close", 10.0);
            writer.write(r);
        }
        return path;
    }
}
