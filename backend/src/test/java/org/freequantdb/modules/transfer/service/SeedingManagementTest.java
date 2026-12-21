package org.freequantdb.modules.transfer.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import java.util.List;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.assertEquals;

class SeedingManagementTest {
    @Test
    void checkingAndIdleViewsAlwaysExposeTheIssueList() {
        var seeding = new SeedingManagement(new ObjectMapper());
        var issues = List.of(Map.of("reason", "missing_torrent_metadata"));
        for (boolean enabled : List.of(true, false)) {
            var empty = (Map<?,?>) seeding.seedingNativeState(Map.of("state", Map.of(), "enabled", enabled));
            assertEquals(List.of(), empty.get("issues"));
            var observed = (Map<?,?>) seeding.seedingNativeState(
                    Map.of("state", Map.of(), "enabled", enabled, "issues", issues));
            assertEquals(issues, observed.get("issues"));
        }
    }
}
