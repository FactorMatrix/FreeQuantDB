package org.freequantdb.modules.planning.service;

import org.freequantdb.infrastructure.sqlite.WorkerRoot;

import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

class OverviewSnapshotTest {
    @TempDir Path root;

    private WorkerRoot guard() throws IOException {
        for (String path : List.of("catalog","data",".state/state")) Files.createDirectories(root.resolve(path));
        Files.writeString(root.resolve(".state/root-id.json"), "{}");
        return new WorkerRoot(root);
    }

    @Test void coalescesConcurrentReadersAndInvalidationsAndRecoversLastGoodView() throws Exception {
        var guard = guard();
        var count = new AtomicInteger();
        var jobs = Executors.newSingleThreadExecutor();
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var json = new ObjectMapper();
        var first = new OverviewSnapshot.Snapshot(guard, json, jobs, args -> {
            int value = count.incrementAndGet();
            if (value == 1) {
                started.countDown();
                try { if (!release.await(5, TimeUnit.SECONDS)) throw new IOException("timeout"); }
                catch (InterruptedException e) { throw new IOException(e); }
            }
            return Map.of("datasets",List.of(value),"totals",Map.of());
        });
        try {
            assertNull(first.get(Map.of(), true, false).get("summary"));
            assertTrue(started.await(5, TimeUnit.SECONDS));
            for (int i = 0; i < 50; i++) assertEquals(1L, first.get(Map.of(),false,true).get("request"));
            first.invalidate(Map.of()); first.invalidate(Map.of());
            assertEquals(2L, first.get(Map.of(),false,true).get("request"));
            release.countDown();
            var ready = until(first, s -> "ready".equals(s.get("state")));
            assertEquals(2L, ready.get("completed"));
            assertEquals(2, count.get());
            assertEquals(3L, first.get(Map.of(), false, true).get("request"));
            var latest = until(first, s -> "ready".equals(s.get("state")));
            first.close();
            var file = root.resolve(".state/state/dashboard-overview.json");
            byte[] persisted = Files.readAllBytes(file);
            var second = new OverviewSnapshot.Snapshot(guard, json, jobs, args -> { throw new IOException("unavailable"); });
            try {
                var old = second.get(Map.of(),true,false);
                assertEquals(Map.of("totals", Map.of(),"datasets",List.of(3)), old.get("summary"));
                var failed = until(second, s -> "failed".equals(s.get("state")));
                assertEquals(latest.get("generation"), failed.get("generation"));
                assertArrayEquals(persisted, Files.readAllBytes(file));
            } finally { second.close(); }
        } finally { release.countDown(); first.close(); jobs.shutdownNow(); }
    }

    private static Map<String,Object> until(OverviewSnapshot.Snapshot s, Predicate<Map<String,Object>> done) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        do {
            var state = s.get(Map.of(), false, false);
            if (done.test(state)) return state;
            Thread.sleep(10);
        } while (System.nanoTime() < end);
        throw new AssertionError("snapshot timed out");
    }

    @Test void scopedReadersJoinAndInvalidationRejectsAnInflightResult() throws Exception {
        var cache = new WorkbenchScopeCache();
        var read = new AtomicInteger();
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        WorkbenchScopeCache.Loader loader = () -> {
            int n = read.incrementAndGet();
            if (n == 1) {
                started.countDown();
                try { assertTrue(release.await(5, TimeUnit.SECONDS)); } catch (InterruptedException e) { throw new IOException(e); }
            }
            return new WorkbenchScopeCache.Scope(Map.of("version",n), List.of());
        };
        var pool = Executors.newFixedThreadPool(4);
        try {
            var results = new ArrayList<Future<WorkbenchScopeCache.Scope>>();
            for (int i = 0; i < 4; i++) results.add(pool.submit(() -> cache.read("scope", loader)));
            assertTrue(started.await(5, TimeUnit.SECONDS));
            cache.invalidate();
            release.countDown();
            for (var future : results) assertEquals(2, future.get(5,TimeUnit.SECONDS).index().get("version"));
            assertEquals(2, read.get());
            cache.publish(cache.generation(), Map.of("scope",new WorkbenchScopeCache.Scope(Map.of("version",3),List.of())));
            assertEquals(3, cache.read("scope", loader).index().get("version"));
        } finally { release.countDown(); pool.shutdownNow(); }
    }
}
