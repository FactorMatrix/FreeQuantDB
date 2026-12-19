package org.freequantdb.modules.seeding.service;

import org.freequantdb.infrastructure.network.NetworkManagement;
import org.freequantdb.infrastructure.network.ListenAddress;
import org.freequantdb.modules.seeding.dto.ProviderRequest;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class SharingManagementTest {
    private final SeedingManagement seed = new SeedingManagement(new ObjectMapper());
    private final NetworkManagement network = new NetworkManagement(new ObjectMapper());

    @Test
    void automaticAndForegroundRequestsDoNotOverwriteSavedOptions() {
        var saved = Map.<String,Object>of("provider_start","2025-05-02", "upload_limit",12345);
        var automatic = new ProviderRequest(true,null,null,null,null,null,null,null);
        assertEquals(Map.of("auto_seed",true), seed.settingsFor(automatic,saved));
        var scoped = new ProviderRequest(false,null,null,"2025-05-03",null,null,42L,null);
        assertEquals(Map.of("provider_start","2025-05-02","provider_end","2025-05-03"),
                seed.settingsFor(scoped,saved));
        var invalid = new ProviderRequest(false,null,null,"2025-05-01",null,null,42L,null);
        assertThrows(IllegalArgumentException.class, () -> seed.settingsFor(invalid,saved));
        assertThrows(IllegalArgumentException.class, () ->
                new ProviderRequest(true,null,null,null,1,null,null,null));
    }

    @Test
    void listenerRequiresOneLiteralAddressAndAValidPort() {
        assertEquals("[::1]:0", ListenAddress.parse("[0:0:0:0:0:0:0:1]:0").toString());
        assertEquals("127.0.0.1:65535", ListenAddress.parse("127.0.0.1:65535").toString());
        for (String invalid : List.of("localhost:1","::1:1","[127.0.0.1]:1","127.0.0.1:65536",
                "127.0.0.1:0,0.0.0.0:0","0.0.0.0:-1","[::1%eth0]:0"))
            assertThrows(IllegalArgumentException.class, () -> ListenAddress.parse(invalid));
    }

    @Test
    void retainOnlyAnInFlightOldVersionAndRequireWholeScopeCoverage() {
        assertEquals(Set.of("serving"), seed.handle("seeding.history", Map.of(
                "active", List.of("current"), "verified", List.of("current", "serving", "retired"),
                "uploading", List.of("serving"), "keepOld", false)));
        assertEquals("ignore", seed.handle("seeding.stop",
                Map.of("scoped", true, "ownsSession", false, "automaticActivated", true)));
        assertEquals("resume_auto", seed.handle("seeding.stop",
                Map.of("scoped", true, "ownsSession", true, "automaticActivated", true)));
        assertEquals(List.of("inside"), seed.handle("seeding.select", Map.of(
                "scopes", List.of("cn/test/base/1d"), "start", "2024-01-01", "end", "2024-01-31",
                "entries", List.of(
                        Map.of("id", "inside", "scope", "cn/test/base/1d", "first", "2024-01-01", "last", "2024-01-31"),
                        Map.of("id", "overlaps", "scope", "cn/test/base/1d", "first", "2023-12-31", "last", "2024-01-05"),
                        Map.of("id", "other", "scope", "cn/test/base/1m", "first", "2024-01-01", "last", "2024-01-31")))));
    }

    @Test
    void replacedVisibleFileTakesPrecedenceOverMissingMetadataOrNativeError() {
        var original = Map.of("regular", true, "size", 20, "mtime", 123L, "device", "7", "inode", "18446744073709551614");
        var replaced = Map.of("regular", true, "size", 20, "mtime", 123L, "device", "7", "inode", "8");
        var verified = Map.of("size", 20, "mtime", 123L);
        assertEquals(Map.of("old", "local_file_changed_or_unverified", "incomplete", "missing_torrent_metadata"),
                seed.handle("seeding.classify", Map.of("entries", List.of(
                        Map.of("id", "old", "files", List.of(original, replaced), "verified", verified, "nativeError", true),
                        Map.of("id", "incomplete", "files", List.of(original), "verified", verified),
                        Map.of("id", "ready", "files", List.of(original), "verified", verified, "metadata", true)))));
        assertEquals(Map.of("count", 256, "pending", true), seed.handle("seeding.restore",
                Map.of("available", 10_000, "automatic", true)));
        assertEquals(Map.of("count", 256, "pending", false), seed.handle("seeding.restore",
                Map.of("available", 256, "automatic", true)));
        assertEquals(Map.of("count", 10_000, "pending", false), seed.handle("seeding.restore",
                Map.of("available", 10_000, "automatic", false)));
    }

    @Test
    void updateExactPeerAndKeepOtherPortsAndProfileCredentialsLocal() {
        var first = Map.of("ip", "127.0.0.1", "port", 12, "enabled", true);
        var other = Map.of("ip", "127.0.0.1", "port", 13, "enabled", true);
        var disabled = Map.of("ip", "127.0.0.1", "port", 12, "enabled", false);
        assertEquals(List.of(disabled, other), network.handle("network.nodes",
                Map.of("current", List.of(first, other), "action", "enable", "item", disabled)));
        assertThrows(IllegalArgumentException.class, () -> network.handle("network.nodes",
                Map.of("current", List.of(other), "action", "enable", "item", disabled)));
        assertEquals(Map.of("action", "none"), network.handle("network.client", Map.of(
                "supported", true, "enable", true, "enabled", true, "active", true, "currentProfile", "custom")));
        assertEquals(Map.of("action", "start", "profile", "custom", "profileRead", "load"),
                network.handle("network.client", Map.of("supported", true, "enable", true,
                        "enabled", true, "active", true, "currentProfile", "custom", "requestedProfile", "custom")));
        assertEquals("none", network.handle("network.host",
                Map.of("action", "start", "supported", true, "known", true, "alive", true)));
    }

    @Test
    void gatewayValidatesEasyTierClientRequestsBeforeCallingNativeCode() {
        var explicit = Map.of("enabled", true, "profile_id", "custom");
        assertEquals(explicit, network.handle("network.client_request", Map.of("action", "join", "options", explicit)));
        assertEquals("请选择是否加入 EasyTier 组网。", assertThrows(IllegalArgumentException.class,
                () -> network.handle("network.client_request", Map.of("action", "join", "options", Map.of("enabled", "true"))))
                .getMessage());
        var badList = Map.of("action", "list", "supported", false, "options", Map.of("id", "custom"));
        assertEquals("读取组网配置列表无需提交参数。", assertThrows(IllegalArgumentException.class,
                () -> network.handle("network.client_request", badList)).getMessage());
        var unsupported = Map.of("action", "get", "supported", false, "options", Map.of("id", "custom"));
        assertEquals("此组网配置用于 Windows 下载端。", assertThrows(IllegalArgumentException.class,
                () -> network.handle("network.client_request", unsupported)).getMessage());
        assertEquals(Map.of("id", "custom"), network.handle("network.client_request",
                Map.of("action", "get", "supported", true, "options", Map.of("id", "custom"))));
    }
}
