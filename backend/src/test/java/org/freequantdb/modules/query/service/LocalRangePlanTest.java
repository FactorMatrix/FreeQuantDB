package org.freequantdb.modules.query.service;

import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.modules.catalog.service.ScopeBounds;

import static org.junit.jupiter.api.Assertions.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LocalRangePlanTest {
    @TempDir Path root;

    @Test void probeOnlyUntrustedMatchedFilesAndKeepTheEstablishedContentIdentity() throws Exception {
        var footers = new ArrayList<String>();
        var parquet = new MarketReadService(null,null,null) {
            @Override public Map<String,Object> groups(GroupsRequest req) {
                footers.add(Path.of(req.path()).getParent().getFileName().toString());
                return Map.of("groups", Map.of("2025-01-03",List.of(0)));
            }
        };
        var planner = new LocalRangePlan(null,null,null,null,parquet,null,null);
        var active = new LinkedHashMap<String,LocalRangePlan.Candidate>();
        var published = new LinkedHashMap<String,Map<String,Object>>();
        var trusted = new LinkedHashMap<String,String>();
        var aliases = new LinkedHashMap<String,String>();
        var expectedFooters = new ArrayList<String>();
        Files.createDirectory(root.resolve("data"));
        for (int i=1; i <= 25; i++) {
            var hash = "%040x".formatted(i);
            var period = "202501%02d".formatted(i);
            var file = "data/" + period + ".parquet";
            var path = root.resolve(".state/history").resolve(hash).resolve(period + ".parquet");
            Files.createDirectories(path.getParent());
            Files.writeString(path,"synthetic range proof");
            Files.createLink(root.resolve(file),path);
            var stamp = new RangeEvidence.Stamp(Files.size(path),i == 2 ? null : Files.getLastModifiedTime(path).to(TimeUnit.NANOSECONDS));
            var date = "2025-01-%02d".formatted(i);
            var entry = new VerifiedMarketRead.Entry(hash,null,period,"day",file,"",null,null,2,1,date,date,List.of(),Map.of(),Map.of());
            active.put(hash, new LocalRangePlan.Candidate(entry,stamp));
            if (i == 1) Files.delete(root.resolve(file));
            if (i <= 10) {
                published.put(period,Map.of("info_hash",hash));
                if (i > 2) trusted.put(hash,"published");
            } else if (i <= 20) {
                published.put(period, Map.of("sha256", HexFormat.of().formatHex(FileOperations.digest(path))));
                trusted.put(hash,"published"); aliases.put(period, hash);
            } else {
                published.put(period, Map.of("sha256","0".repeat(64))); expectedFooters.add(hash);
            }
        }
        var contract = new org.freequantdb.modules.query.vo.MarketRegistryView.Contract(
                "cn/stock/base/1m", "cn/stock/base", "stock", "1m",
                Map.of("timezone", "UTC"), Map.of(), Map.of(), Set.of());
        var actual = planner.observe(root, contract,
                new ScopeBounds.Bounds("2025-01-02", null),List.copyOf(active.keySet()),active,published);
        assertEquals(expectedFooters, footers);
        assertEquals(new HashSet<>(expectedFooters), actual.dates().keySet());
        assertTrue(actual.dates().values().stream().allMatch(days -> days.equals(Set.of("2025-01-03"))));
        assertEquals(aliases,actual.aliases());
        assertEquals(trusted,actual.trusted());
    }
}
