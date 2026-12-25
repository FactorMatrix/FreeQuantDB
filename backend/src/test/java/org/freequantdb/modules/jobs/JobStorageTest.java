package org.freequantdb.modules.jobs;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.*;

class JobStorageTest {
    @Test
    void onlyAuthorizedQueuedJobsStartAndLateResultsCannotOverwriteCancellation(@TempDir Path root) {
        String db = root.resolve("jobs.sqlite3").toString();
        org.freequantdb.infrastructure.sqlite.SqliteAccess.initialize(db);
        var jobs = new JobStorage(new ObjectMapper());
        jobs.initialize(db);
        jobs.create(db, new JobStorage.Submission("a", "catalog_refresh", "owner", Map.of("value", 1)));
        jobs.create(db, new JobStorage.Submission("b", "subscription_check", "owner", Map.of()));
        assertEquals(List.of(new JobStorage.Pending("a", "catalog_refresh")),
                jobs.queued(db, List.of("a","b"), List.of("b")));
        assertFalse(jobs.update(db,"a", JobChange.complete("{}")));
        assertTrue(jobs.update(db,"a", JobChange.start()));
        assertTrue(jobs.ownerRunning(db, List.of("a")));
        assertFalse(jobs.update(db,"a", JobChange.start()));
        assertTrue(jobs.update(db,"a", JobChange.progress(.5, "reading")));
        assertTrue(jobs.update(db,"a", JobChange.cancel()));
        assertFalse(jobs.update(db,"a", JobChange.complete("{}")));
        assertFalse(jobs.update(db,"a", JobChange.failed("late")));
        assertTrue(jobs.update(db,"b", JobChange.cancel()));
        assertTrue(jobs.queued(db, List.of("a","b"), List.of()).isEmpty());
        assertEquals("cancelled", jobs.get(db,"a").get("status"));
        assertEquals(2, jobs.recent(db).size());
        assertThrows(IllegalArgumentException.class, () -> jobs.get(db,"unknown"));
    }

    @Test
    void recentPagePaginatesAndOmitsOversizedPayloadsWhileGetReturnsFull(@TempDir Path root) {
        String db = root.resolve("jobs-page.sqlite3").toString();
        org.freequantdb.infrastructure.sqlite.SqliteAccess.initialize(db);
        var jobs = new JobStorage(new ObjectMapper());
        jobs.initialize(db);
        jobs.create(db, new JobStorage.Submission("small", "catalog_refresh", "owner", Map.of("k", "v")));
        jobs.update(db, "small", JobChange.start());
        jobs.update(db, "small", JobChange.complete("{\"added\":1}"));

        jobs.create(db, new JobStorage.Submission("big", "catalog_refresh", "owner", Map.of("k", "v")));
        jobs.update(db, "big", JobChange.start());
        String huge = "{\"data\":\"" + "x".repeat(12_000) + "\"}";
        jobs.update(db, "big", JobChange.complete(huge));

        var page = jobs.recentPage(db, 0, 1);
        assertEquals(2, page.total());
        assertEquals(0, page.offset());
        assertEquals(1, page.limit());
        assertEquals(1, page.jobs().size());

        var all = jobs.recentPage(db, 0, 10);
        var bigRow = all.jobs().stream().filter(r -> "big".equals(r.get("id"))).findFirst().orElseThrow();
        assertNull(bigRow.get("result"));
        assertEquals(Boolean.TRUE, bigRow.get("result_omitted"));
        assertTrue(((Number) bigRow.get("result_bytes")).intValue() > 12_000);

        var smallRow = all.jobs().stream().filter(r -> "small".equals(r.get("id"))).findFirst().orElseThrow();
        assertNotNull(smallRow.get("result"));
        assertNull(smallRow.get("result_omitted"));

        var full = jobs.get(db, "big");
        assertNotNull(full.get("result"));
    }
}
