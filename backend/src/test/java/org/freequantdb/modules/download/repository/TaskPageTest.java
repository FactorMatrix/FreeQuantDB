package org.freequantdb.modules.download.repository;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.freequantdb.infrastructure.sqlite.SqliteAccess;
import org.freequantdb.modules.storage.repository.InventoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

class TaskPageTest {
    @Test void totalsIncludeOtherPagesAndUseTheSameVisibleState(@TempDir Path root) {
        String path = root.resolve("db").toString();
        var json = new ObjectMapper();
        var tasks = new TaskStorage(json, mock(InventoryStorage.class));
        SqliteAccess.initialize(path);
        SqliteAccess.transaction(path,false, db -> {
            try (var stmt = db.prepareStatement("INSERT INTO tasks(id,body,status,progress,updated_at) VALUES(?,?,?,?,?)")) {
                for (int i = 1; i <= 4; i++) {
                    stmt.setString(1,"id" + i);
                    stmt.setString(2,json.writeValueAsString(Map.of("origin","subscription",
                            "entry", Map.of("dataset","synthetic","frequency","custom","size",i,
                                    "trading_date","2025-12-01"))));
                    stmt.setString(3,i == 1 ? "complete" : "queued");
                    stmt.setDouble(4,i == 1 ? 1 : 0);
                    stmt.setInt(5,i);
                    stmt.executeUpdate();
                }
            }
            try (var stmt = db.createStatement()) {
                stmt.execute("INSERT INTO hidden_task_history VALUES('id4')");
            }
            return true;
        });
        var page = tasks.page(path, List.of("id2"), Map.of("month","2025","scope","synthetic/custom"), 1, 1);
        assertEquals(3, page.total());
        assertEquals("id2",page.rows().get(0).get("id"));
        assertEquals(Map.of("paused",1,"queued",1,"complete",1),page.counts());
        assertEquals(1.0/6, page.groups().get(0).get("progress"));
        var paused = tasks.page(path,List.of("id2"),Map.of("status","paused","exact_month","2025-12"),0,10);
        assertEquals(1, paused.total());
        assertEquals("id3",paused.rows().get(0).get("id"));
        assertEquals(2,tasks.page(path,List.of(),Map.of("status_group","active"),9,1).total());
        assertEquals(0,tasks.page(path,List.of(),Map.of("scope","unknown"),0,1).total());

        // Two completed rows in one SQL group. A missing size falls back to mean progress.
        SqliteAccess.transaction(path,false, db -> {
            try (var stmt = db.createStatement()) {
                stmt.execute("UPDATE tasks SET status='complete', progress=1, body=json_remove(body,'$.entry.size') WHERE id='id2'");
            }
            return true;
        });
        var grouped = tasks.page(path,List.of(),Map.of(),0,1);
        assertEquals(1,grouped.rows().size());
        assertEquals(Map.of("paused",1,"complete",2), grouped.counts());
        var summary = grouped.groups().get(0);
        assertEquals(3,summary.get("subscription_tasks"));
        assertNull(summary.get("size"));
        assertEquals(2.0/3,summary.get("progress"));
    }
}
