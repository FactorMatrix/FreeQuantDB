package org.freequantdb.infrastructure.torrent;

import org.freequantdb.infrastructure.network.PeerPolicy;
import org.freequantdb.modules.download.service.TorrentPolicy;

import com.frostwire.jlibtorrent.Address;
import com.frostwire.jlibtorrent.SettingsPack;
import com.frostwire.jlibtorrent.swig.ip_filter;
import com.frostwire.jlibtorrent.swig.settings_pack;
import com.frostwire.jlibtorrent.swig.session;
import com.frostwire.jlibtorrent.swig.session_params;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class TorrentPeerClassesTest {
    @TempDir Path directory;

    @Test
    void upstreamJniCannotStartAnOptedInCandidateSession() {
        assumeFalse(TorrentPeerClasses.available(), "Requires the stock jlibtorrent binding");
        var runtimes = new TorrentSessions(new TorrentPolicy(), new PeerPolicy());
        assertEquals(Map.of("peer_classes", false), runtimes.handle("bt.session.capabilities", Map.of()));
        var result = assertThrows(IllegalArgumentException.class, () ->
                runtimes.handle("bt.session.open", Map.of("priority_rules", List.of())));
        assertTrue(result.getMessage().contains("native peer-class scheduling"));
    }

    @Test
    void patchedBindingChangesNativeUploadPriorityWithoutChangingGlobalPriority() {
        requireBindings();

        var settings = new SettingsPack().listenInterfaces("");
        settings.setEnableDht(false);
        settings.setEnableLsd(false);
        var params = new session_params(settings.swig());
        var nativeSession = new session(params);
        try {
            var classes = new TorrentPeerClasses(nativeSession);
            int normal = classes.global();
            int high = classes.create("fqdb-synthetic-high-priority");
            try {
                assertNotEquals(normal, high);
                assertTrue(high >= 0 && high < 32);
                int normalBefore = classes.uploadPriority(normal);
                classes.configureHighPriority(high);
                assertEquals(8, classes.uploadPriority(high));
                assertEquals(normalBefore, classes.uploadPriority(normal));
                assertTrue(classes.uploadPriority(high) > normalBefore);
            } finally {
                classes.delete(high);
            }
        } finally {
            nativeSession.delete();
            params.delete();
            settings.swig().delete();
        }
    }

    @Test
    void sessionReportsWhichAddressesHaveTheNewNativeClass() throws Exception {
        requireBindings();
        var settings = TorrentSessionSettings.startup("127.0.0.1:0", false, null, "", 32_000, 0, 64);
        try (var runtime = new TorrentSession(new TorrentPolicy(), directory, false, null, settings)) {
            var rules = List.of(Map.of("ip", "127.0.0.1", "level", "high"),
                    Map.of("ip", "127.0.0.2", "level", "normal"));
            var state = runtime.configurePriority(new PeerPolicy(), rules);
            var applied = (List<?>) state.get("rules");
            var high = (Map<?, ?>) applied.get(0);
            var normal = (Map<?, ?>) applied.get(1);
            long original = ((Number) normal.get("class_mask")).longValue();
            long extra = 1L << ((Number) state.get("high_class_id")).intValue();
            assertEquals(original | extra, high.get("class_mask"));
            assertEquals(8, high.get("native_upload_priority"));
            assertEquals("waiting_connection", high.get("state"));
            assertEquals(32_000L, state.get("global_upload_limit"));
            assertEquals(state, runtime.priorityStatus());
        }
    }

    @Test
    void priorityKeepsTheExistingAccessRules() {
        requireBindings();
        var settings = new SettingsPack().listenInterfaces("");
        settings.setEnableDht(false);
        var params = new session_params(settings.swig());
        var session = new session(params);
        var access = new ip_filter();
        var blocked = new Address("192.0.2.10");
        var allowed = new Address("192.0.2.20");
        try {
            access.add_rule(blocked.swig(), blocked.swig(), 1);
            session.set_ip_filter(access);
            try (var priority = new TorrentSessionPriority(new PeerPolicy(), session, Map::of)) {
                priority.apply(List.of(Map.of("ip", blocked.toString()), Map.of("ip", allowed.toString())));
                priority.apply(List.of());
                var after = session.get_ip_filter();
                try {
                    assertEquals(1, after.access(blocked.swig()));
                    assertEquals(0, after.access(allowed.swig()));
                } finally {
                    after.delete();
                }
            }
        } finally {
            access.delete();
            session.delete();
            params.delete();
            settings.swig().delete();
        }
    }

    @Test
    void priorityRefusesClassOutsideNativeFilterWithoutChangingTheGlobalCap() {
        requireBindings();
        var settings = new SettingsPack().listenInterfaces("").uploadRateLimit(123456);
        settings.setEnableDht(false);
        var params = new session_params(settings.swig());
        var session = new session(params);
        try {
            var classes = new TorrentPeerClasses(session);
            for (int index = 3; index < 32; index++)
                assertEquals(index, classes.create("synthetic-" + index));
            assertThrows(IllegalStateException.class,
                    () -> new TorrentSessionPriority(new PeerPolicy(), session, Map::of));
            var effective = session.get_settings();
            try {
                assertEquals(123456, effective.get_int(settings_pack.int_types.upload_rate_limit.swigValue()));
            } finally {
                effective.delete();
            }
        } finally {
            session.delete();
            params.delete();
            settings.swig().delete();
        }
    }

    private static void requireBindings() {
        if (Boolean.getBoolean("fqdb.requirePatchedPeerClasses"))
            assertTrue(TorrentPeerClasses.available(), "Candidate build must contain the native peer-class binding");
        else
            assumeTrue(TorrentPeerClasses.available(), "Use the patched candidate artifacts to test native peer classes");
    }
}
