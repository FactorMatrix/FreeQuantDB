package org.freequantdb.modules.easytier.service;

import org.junit.jupiter.api.Test;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

class EasyTierIsolatedWorkerTest {
    @Test void looksUpTheUnprivilegedWorkerViaTheSystemAccountDatabase() throws Exception {
        org.junit.jupiter.api.Assumptions.assumeTrue(System.getProperty("os.name").equals("Linux"));
        String user = System.getProperty("user.name");
        if (!"root".equals(user)) {
            var account = EasyTierIsolatedInstances.Account.get(user);
            assertNotEquals(0, account.uid());
            assertTrue(java.nio.file.Path.of(account.home()).isAbsolute());
        }
        assertThrows(IllegalArgumentException.class, () -> EasyTierIsolatedInstances.Account.get("root"));
        assertThrows(java.io.IOException.class, () -> EasyTierIsolatedInstances.Account.get("no-such-fqdb-synthetic-local-account"));
    }

    @Test void reportsCompletedTasksOnceAndEmitsFailureBeforeShutdown() {
        var pending = new LinkedHashSet<Object>(List.of("one", "two", "three"));
        var finished = Map.of("id", "one", "status", "complete", "metrics", Map.of("downloaded", 12));
        var failed = Map.of("id", "two", "status", "failed", "reason", "connection lost");
        var active = Map.of("id", "three", "status", "downloading");
        var result = EasyTierIsolatedWorker.events(List.of(active, finished, failed), pending);
        assertEquals("EasyTier download did not complete", result.get("error"));
        assertEquals(List.of("one", "two"), ((List<?>) result.get("events")).stream()
                .map(event -> ((Map<?, ?>) event).get("info_hash")).toList());
        assertEquals(List.of("two", "three"), List.copyOf(pending));
    }
}
