package org.freequantdb.infrastructure.sqlite;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class WorkerRootTest {
    @TempDir Path root;

    @Test
    void deferredJobsRequireTheOriginalDirectoriesAndMarker() throws Exception {
        for (String name : new String[]{".state", "data", "catalog"}) Files.createDirectory(root.resolve(name));
        Path marker = root.resolve(".state/root-id.json");
        Files.writeString(marker, "\"original\"");
        var owner = new WorkerRoot(root);
        owner.requireDatabase(root.resolve(".state/state/index.sqlite3"));
        assertThrows(IllegalArgumentException.class, () -> owner.requireDatabase(root.resolve("other.sqlite3")));
        assertEquals(root, owner.checked());

        Files.move(root.resolve("data"), root.resolve("original-data"));
        assertThrows(IllegalArgumentException.class, owner::checked);
        assertFalse(Files.exists(root.resolve("data")));
        Files.createDirectory(root.resolve("data"));
        assertThrows(IllegalArgumentException.class, owner::checked);
        Files.delete(root.resolve("data"));
        Files.move(root.resolve("original-data"), root.resolve("data"));
        assertEquals(root, owner.checked());

        Files.move(marker, marker.resolveSibling("previous-marker"));
        Files.writeString(marker, "\"original\"");
        assertThrows(IllegalArgumentException.class, owner::checked);
        assertThrows(IllegalArgumentException.class, () -> owner.checkedRecently(0));
    }
}
