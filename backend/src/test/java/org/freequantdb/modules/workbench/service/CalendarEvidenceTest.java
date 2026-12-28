package org.freequantdb.modules.workbench.service;

import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.model.InventoryRevisions;

import org.freequantdb.infrastructure.network.PeerPolicy;
import org.freequantdb.infrastructure.torrent.TorrentSessions;
import org.freequantdb.modules.catalog.service.CatalogPresentation;
import org.freequantdb.modules.download.repository.TaskStorage;
import org.freequantdb.modules.download.service.TorrentPolicy;
import org.freequantdb.modules.catalog.service.PublicationInputs;
import org.freequantdb.modules.catalog.service.CoverageService;
import org.freequantdb.modules.market.service.MarketDefinitions;
import org.freequantdb.modules.market.service.MinuteDayIndex;
import org.freequantdb.modules.query.service.ParquetEvidenceService;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;
import org.freequantdb.modules.storage.repository.InventoryStorage;
import org.freequantdb.modules.storage.repository.RegistryStorage;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class CalendarEvidenceTest {
    private final ObjectMapper json = new ObjectMapper();
    private final InventoryRevisions revisions = new InventoryRevisions();
    private final ParquetEvidenceService parquet = spy(new ParquetEvidenceService(new MinuteDayIndex(json), new PublicationInputs()));
    private final CalendarEvidence calendar = new CalendarEvidence(json, new InventoryQueryStorage(json, revisions),
            new TaskStorage(json, new InventoryStorage(json, revisions)),
            new TorrentSessions(new TorrentPolicy(), new PeerPolicy()), parquet);
    private static final String SCOPE = "cn/stock/base/1d";
    private static final List<String> FIELDS = List.of("instrument", "trading_date");
    private static final Map<String, Object> INDEX = Map.of("dataset", "cn/stock/base", "frequency", "1d",
            "kind", "market", "fields", FIELDS, "instrument_column", "instrument", "time_column", "trading_date");

    @TempDir Path directory;

    @Test
    void readsOneReadyFooterAndRecognizesARevisionAndAnInterruptedDownload() throws Exception {
        var root = directory.toRealPath();
        var ready = descriptor(LocalDate.of(2026, 12, 1), "a".repeat(40));
        var missing = descriptor(LocalDate.of(2026, 12, 2), "b".repeat(40));
        var file = root.resolve((String) ready.get("file"));
        var database = root.resolve(".state/state/index.sqlite3");
        writeParquet(file);
        var stat = LocalFileEvidence.stamp(file);
        ready.put("size_bytes", Math.toIntExact(stat.get(2).longValue()));
        new RegistryStorage(json, new MarketDefinitions(json)).registryInitialize(Map.of("path", database.toString()));
        try (var connection = DriverManager.getConnection("jdbc:sqlite:" + database);
                var entries = connection.prepareStatement("INSERT INTO entries(hash,dataset,frequency,day,version,body,scope) VALUES(?,?,?,?,?,?,?)");
                var active = connection.prepareStatement("INSERT INTO active(dataset,frequency,day,hash,verified_at,mtime_ns,size,scope) VALUES(?,?,?,?,?,?,?,?)");
                var tasks = connection.prepareStatement("INSERT INTO tasks(id,body,status) VALUES(?,'{}','downloading')")) {
            entries.setString(1, (String) ready.get("info_hash"));
            entries.setString(2, "cn/stock/base");
            entries.setString(3, "1d");
            entries.setString(4, "2026-12-01");
            entries.setInt(5, 1);
            entries.setString(6, json.writeValueAsString(ready));
            entries.setString(7, "cn/stock/base/1d");
            entries.executeUpdate();
            active.setString(1, "cn/stock/base");
            active.setString(2, "1d");
            active.setString(3, "2026-12-01");
            active.setString(4, (String) ready.get("info_hash"));
            active.setString(5, "2026-12-01T00:00:00Z");
            active.setLong(6, stat.get(3).longValue());
            active.setLong(7, stat.get(2).longValue());
            active.setString(8, "cn/stock/base/1d");
            active.executeUpdate();
            tasks.setString(1, (String) missing.get("info_hash"));
            tasks.executeUpdate();
        }

        var rows = calendar.observe(root, INDEX, List.of(missing, ready));
        assertEquals("missing", CoverageService.downloadStatus(rows.get(0)));
        assertEquals("paused", CatalogPresentation.object(rows.get(0), "task").get("status"));
        assertEquals("available", rows.get(1).get("local_status"));
        assertEquals("current", rows.get(1).get("version_status"));
        assertEquals("2026-12-01", CatalogPresentation.object(rows.get(1), "observed").get("end_date"));

        var revision = new LinkedHashMap<>(ready);
        revision.put("info_hash", "c".repeat(40));
        revision.put("rows", 2);
        var changed = calendar.observe(root, INDEX, List.of(revision)).get(0);
        assertEquals("revision", CoverageService.downloadStatus(changed));
        assertEquals(List.of("2026-12-01", "2026-12-01"), changed.get("local_range"));
        verify(parquet, times(1)).inspectLight(file, FIELDS, "instrument", "trading_date");
    }

    @Test
    void missingScopeSkipsParquetAndRequiresNoLocalState() {
        var descriptors = IntStream.range(0, 130).mapToObj(offset ->
                descriptor(LocalDate.of(2026, 1, 1).plusDays(offset), "a".repeat(40))).toList();
        descriptors.forEach(row -> {
            row.put("local_status", "missing");
            row.put("status", "missing");
        });
        var rows = calendar.observe(directory, INDEX, descriptors);
        assertEquals(130, rows.size());
        assertEquals(descriptors, rows);
        assertTrue(rows.stream().allMatch(row -> "missing".equals(CoverageService.downloadStatus(row))));
        verifyNoInteractions(parquet);
        assertFalse(Files.exists(directory.resolve(".state")));
    }

    @Test
    @EnabledOnOs(OS.LINUX)
    void outsideSymlinkIsNeverOpenedAndAnInsideLinkUsesItsRealFooter() throws Exception {
        var root = Files.createDirectory(directory.resolve("root")).toRealPath();
        var first = descriptor(LocalDate.of(2026, 12, 1), "a".repeat(40));
        var second = descriptor(LocalDate.of(2026, 12, 2), "b".repeat(40));
        Path externalFile = directory.resolve("outside.parquet");
        Path internalFile = root.resolve("inside.parquet");
        writeParquet(externalFile);
        writeParquet(internalFile);
        Path escape = root.resolve((String) first.get("file"));
        Path inside = root.resolve((String) second.get("file"));
        Files.createDirectories(inside.getParent());
        Files.createSymbolicLink(escape, externalFile);
        Files.createSymbolicLink(inside, internalFile);
        second.put("size_bytes", Math.toIntExact(Files.size(internalFile)));

        var rows = calendar.observe(root, INDEX, List.of(first, second));
        assertEquals("invalid", rows.get(0).get("local_status"));
        assertEquals("available", rows.get(1).get("local_status"));
        verify(parquet, times(1)).inspectLight(internalFile, FIELDS, "instrument", "trading_date");
        verifyNoMoreInteractions(parquet);
    }

    @Test
    void readOnlyScanRetriesOneFileChangeAndReportsAnUnstableFile() throws Exception {
        var root = directory.toRealPath();
        var row = descriptor(LocalDate.of(2026, 12, 1), "a".repeat(40));
        String name = "data/" + CatalogManifest.filePath(SCOPE, "20261201");
        row.put("file", name);
        row.put("path", name.substring(5) + ".json");
        var file = root.resolve(name);
        writeParquet(file);
        row.put("size_bytes", Math.toIntExact(Files.size(file)));
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var alwaysChange = new java.util.concurrent.atomic.AtomicBoolean();
        org.mockito.Mockito.doAnswer(call -> {
            Object result = call.callRealMethod();
            if (reads.getAndIncrement() == 0 || alwaysChange.get())
                Files.setLastModifiedTime(file, java.nio.file.attribute.FileTime.fromMillis(Files.getLastModifiedTime(file).toMillis() + 2000));
            return result;
        }).when(parquet).inspect(org.mockito.ArgumentMatchers.eq(file), org.mockito.ArgumentMatchers.anyList(),
                org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.anyBoolean(), org.mockito.ArgumentMatchers.anyBoolean(),
                org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.anyString());
        var observed = calendar.inspectPackage(root, INDEX, row, false, false, true, true, false);
        assertEquals(2, reads.get());
        assertEquals("available", observed.get("local_status"));
        assertTrue(observed.containsKey("_file_stat"));
        alwaysChange.set(true);
        var unstable = calendar.inspectPackage(root, INDEX, row, false, false, true, true, false);
        assertEquals(4, reads.get());
        assertEquals("invalid", unstable.get("local_status"));
        assertFalse(unstable.containsKey("_file_stat"));
    }

    private static Map<String, Object> descriptor(LocalDate date, String identity) {
        String period = date.toString().replace("-", "");
        String file = CatalogManifest.filePath(SCOPE, period);
        return new LinkedHashMap<>(Map.ofEntries(
                Map.entry("period", period), Map.entry("period_kind", "day"),
                Map.entry("start_date", date.toString()), Map.entry("end_date", date.toString()),
                Map.entry("rows", 1), Map.entry("instruments", 1), Map.entry("trading_days", 1), Map.entry("size_bytes", 1),
                Map.entry("path", file + ".json"), Map.entry("file", "data/" + file),
                Map.entry("info_hash", identity), Map.entry("magnet_status", "available")));
    }

    private static void writeParquet(Path file) throws Exception {
        Files.createDirectories(file.getParent());
        var schema = MessageTypeParser.parseMessageType(
                "message synthetic { required binary instrument (UTF8); required int32 trading_date (DATE); }");
        try (var writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withConf(new PlainParquetConfiguration()).withType(schema).build()) {
            writer.write(new SimpleGroup(schema).append("instrument", "SYNTHETIC.SZ")
                    .append("trading_date", (int) LocalDate.of(2026, 12, 1).toEpochDay()));
        }
    }
}
