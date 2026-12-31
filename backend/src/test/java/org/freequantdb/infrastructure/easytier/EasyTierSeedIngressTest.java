package org.freequantdb.infrastructure.easytier;

import org.junit.jupiter.api.Test;

import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;

class EasyTierSeedIngressTest {
    @Test void followsOnlyTheAuthorizedLoopbackPortAndClosesClientsWhenPaused() throws Exception {
        var io = Executors.newCachedThreadPool();
        try (var target = EasyTierLocalCore.listener();
             var ingress = new EasyTierSeedIngress(target::getLocalPort, io);
             var changed = new EasyTierSeedIngress(new java.util.function.Supplier<Integer>() {
                 final AtomicInteger calls = new AtomicInteger();
                 public Integer get() { return calls.getAndIncrement() == 0 ? target.getLocalPort() : null; }
             }, io)) {
            assertFalse(changed.ready());
            try (var abandoned = target.accept()) {
                abandoned.setSoTimeout(2000);
                assertEquals(-1, abandoned.getInputStream().read());
            }
            ingress.enable();
            try (var peer = new Socket("127.0.0.1", ingress.port()); var bt = target.accept()) {
                peer.setSoTimeout(2000);
                bt.setSoTimeout(2000);
                byte[] data = "synthetic".getBytes(StandardCharsets.UTF_8);
                peer.getOutputStream().write(data);
                assertArrayEquals(data, bt.getInputStream().readNBytes(data.length));
                bt.getOutputStream().write(data);
                assertArrayEquals(data, peer.getInputStream().readNBytes(data.length));
                ingress.pause();
                assertEquals(-1, peer.getInputStream().read());
                assertEquals(-1, bt.getInputStream().read());
                try (var paused = new Socket("127.0.0.1", ingress.port())) {
                    paused.setSoTimeout(2000);
                    assertEquals(-1, paused.getInputStream().read());
                }
            }
        } finally {
            io.shutdownNow();
            io.awaitTermination(2, TimeUnit.SECONDS);
        }
    }

    @Test void credentialsListAndRevokeNeverReturnTheDeviceKey() {
        String id = "c132e93e-146d-43e7-b2ef-27974b840e32";
        var row = Map.of("credential_id", id, "expiry_unix", "1900000000", "credential_secret", "synthetic-device-key", "reusable", false);
        assertEquals(Map.of("id", id, "expires_at", "2030-03-17T17:46:40+00:00", "reusable", false), EasyTierHostCredentials.summary(row));
        Function<List<String>, Object> command = argv -> {
            if (argv.equals(List.of("credential", "list"))) return Map.of("credentials", List.of(row));
            if (argv.equals(List.of("credential", "generate", "--ttl", "3600", "--reusable", "false"))) return row;
            assertEquals(List.of("credential", "revoke", "--", id), argv);
            return Map.of("success", true);
        };
        assertEquals(List.of(EasyTierHostCredentials.summary(row)), EasyTierHostCredentials.execute("list", Map.of(), command));
        var issued = EasyTierHostCredentials.summary(row);
        issued.put("credential", "synthetic-device-key");
        assertEquals(issued, EasyTierHostCredentials.execute("issue", Map.of("ttl", 3600, "reusable", false), command));
        assertEquals(true, EasyTierHostCredentials.execute("revoke", Map.of("credential", id), command));
        assertThrows(IllegalArgumentException.class, () -> EasyTierHostCredentials.execute("revoke", Map.of("credential", "bad!"), command));
    }

    @Test void noTunClientWithDhcpAndSeedPortOpensOnlyThatBtPort() {
        var config = new EasyTierConfig(new com.fasterxml.jackson.databind.ObjectMapper());
        var profile = Map.<String, Object>of(
                "network_name", "freequantdb-public",
                "network_secret", "test-secret",
                "bootstrap", List.of("tcp://127.0.0.1:11010"));
        String toml = (String) config.configNoTun(Map.of(
                "profile", profile,
                "hostname", "fqdb-bt-v1-45678",
                "subnet", "10.189.0.0/16",
                "proxy", 51868,
                "seedPort", 45678));
        assertTrue(toml.contains("dhcp = \"10.189.0.0/16\""));
        assertTrue(toml.contains("socks5_proxy = \"socks5://127.0.0.1:51868\""));
        assertTrue(toml.contains("name = \"fqdb-inbound\""));
        assertTrue(toml.contains("default_action = 2"));
        assertTrue(toml.contains("source_ips = [\"10.189.0.0/16\"]"));
        assertTrue(toml.contains("ports = [\"45678\"]"));
        assertFalse(toml.contains("destination_ips = [\"/32\"]"));
        assertFalse(toml.contains("8787"));
    }
}
