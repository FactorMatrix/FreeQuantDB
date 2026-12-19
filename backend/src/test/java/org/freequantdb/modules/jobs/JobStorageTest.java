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
}
