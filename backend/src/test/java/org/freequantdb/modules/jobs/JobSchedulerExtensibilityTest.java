package org.freequantdb.modules.jobs;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Verify that new job types plug into {@link JobScheduler} without modifying scheduler code. */
class JobSchedulerExtensibilityTest {
    @TempDir Path dir;

    @Test
    void executesCustomRegisteredJobHandlerWithoutModifyingScheduler() throws Exception {
        Path root = dir.toRealPath();
        Files.createDirectories(root.resolve("catalog"));
        Files.createDirectories(root.resolve("data"));
        Files.createDirectories(root.resolve(".state/state"));
        Files.writeString(root.resolve(".state/root-id.json"), "\"0123456789abcdef0123456789abcdef\"");
        Path db = root.resolve(".state/state/index.sqlite3");
        SqliteAccess.initialize(db.toString());

        var json = new ObjectMapper();
        var invalidated = new AtomicBoolean(false);
        JobHandler customHandler = new JobHandler() {
            @Override public String kind() { return "custom_validation_sweep"; }
            @Override public Object execute(JobContext context, Map<String, Object> payload) {
                return Map.of("checked_scope", payload.get("scope"), "job", context.jobId());
            }
        };

        var scheduler = new JobScheduler(new JobStorage(json), new JobManagement(), json, List.of(customHandler));
        assertTrue(scheduler.supportsKind("custom_validation_sweep"));
        scheduler.open("owner-1", db.toString(), new WorkerRoot(root), Map.of(), () -> invalidated.set(true));
        try {
            var submitted = scheduler.submit("owner-1", "custom_validation_sweep", Map.of("scope", "macro/gdp"));
            String jobId = (String) submitted.get("job_id");
            assertNotNull(jobId);

            Map<String, Object> state = null;
            for (int i = 0; i < 100; i++) {
                state = scheduler.get("owner-1", jobId);
                if ("complete".equals(state.get("status")) || "failed".equals(state.get("status"))) break;
                Thread.sleep(20);
            }
            assertNotNull(state);
            assertEquals("complete", state.get("status"), "Unexpected job state: " + state);
            assertTrue(invalidated.get(), "Handler with invalidatesInventory=true must notify owner");
            @SuppressWarnings("unchecked")
            var result = (Map<String, Object>) state.get("result");
            assertEquals("macro/gdp", result.get("checked_scope"));
        } finally {
            while (!scheduler.close("owner-1")) Thread.sleep(20);
        }
    }
}
