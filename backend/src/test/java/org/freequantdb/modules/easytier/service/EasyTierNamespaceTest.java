package org.freequantdb.modules.easytier.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class EasyTierNamespaceTest {
    @TempDir Path root;

    @Test void onlyTheConfirmedListenerGetsAnAtomicPortRule() throws Exception {
        var commands = new ArrayList<String>();
        var network = network(commands, "10.70.32.2%fqdbtun0:35171", 97, "10.70.32.2", "[35171]", "drop");
        network.allowPort(35171, 97);
        assertEquals(List.of("flush set inet fqdb_easytier bt\nadd element inet fqdb_easytier bt { 35171 }\n"), commands);
        network.allowPeers(List.of(List.of("10.70.32.3", 35172)));
        assertEquals("flush set inet fqdb_easytier peer\nadd element inet fqdb_easytier peer { 10.70.32.3 . 35172 }\n", commands.get(1));
    }

    @Test void invalidBindWrongOwnerWrongDeviceAndLeakingFirewallAllRevoke() throws Exception {
        var commands = new ArrayList<String>();
        assertThrows(IllegalArgumentException.class,
                () -> network(commands, "0.0.0.0:35171", 97, "10.70.32.2", "[35171]", "drop").allowPort(35171, 97));
        assertEquals(List.of(EasyTierNamespace.REVOKE), commands);
        commands.clear();
        assertThrows(IllegalArgumentException.class,
                () -> network(commands, "10.70.32.2:35171", 98, "10.70.32.2", "[35171]", "drop").allowPort(35171, 97));
        assertEquals(List.of(EasyTierNamespace.REVOKE), commands);
        commands.clear();
        assertThrows(IllegalArgumentException.class,
                () -> network(commands, "10.70.32.2:35171", 97, "10.70.32.1", "[35171]", "drop").allowPort(35171, 97));
        assertEquals(List.of(EasyTierNamespace.REVOKE), commands);
        commands.clear();
        assertThrows(IllegalArgumentException.class,
                () -> network(commands, "10.70.32.2:35171", 97, "10.70.32.2", "[35171,35172]", "drop").allowPort(35171, 97));
        assertEquals(EasyTierNamespace.REVOKE, commands.get(commands.size() - 1));
        commands.clear();
        assertThrows(IllegalArgumentException.class,
                () -> network(commands, "10.70.32.2:35171", 97, "10.70.32.2", "[35171]", "accept").allowPort(35171, 97));
        assertEquals(EasyTierNamespace.REVOKE, commands.get(commands.size() - 1));
    }

    @Test void failedFirewallRevocationDisconnectsNat() {
        var network = service().new Network("SYNTHETIC", "10.70.32.2", root, Map.of(), (args, input, seconds) -> {
            throw new IOException("synthetic netlink failure");
        });
        network.nat = new StubProcess();
        assertThrows(IOException.class, network::revoke);
        assertFalse(network.nat.isAlive());
    }

    @Test void rpcRejectsAnAdditionalNonLoopbackListener() {
        var rules = new EasyTierIsolation();
        String local = "LISTEN 0 5 127.0.0.1%lo:15888 0.0.0.0:* users:((\"easytier-core\",pid=97,fd=4))";
        assertEquals(true, rules.handle("easytier.isolation_confirm_rpc", Map.of("listing", local, "port", 15888, "owner", 97)));
        for (String external : List.of("0.0.0.0:15888", "[::]:15888", "10.70.32.2:15888")) {
            assertThrows(IllegalArgumentException.class, () -> rules.handle("easytier.isolation_confirm_rpc",
                    Map.of("listing", local + "\n" + local.replace("127.0.0.1%lo:15888", external),
                            "port", 15888, "owner", 97)));
        }
        assertTrue(EasyTierNamespace.insideSubnet("10.70.32.2", "10.70.32.0/24"));
        assertFalse(EasyTierNamespace.insideSubnet("10.70.32.0", "10.70.32.0/24"));
        assertFalse(EasyTierNamespace.insideSubnet("10.70.32.255", "10.70.32.0/24"));
    }

    @Test @EnabledOnOs(OS.LINUX)
    void slirpReadinessAndExitUseKernelPipesThroughPrivateMountLauncher() throws Exception {
        Path launcher = root.resolve("SYNTHETIC-unshare");
        Files.writeString(launcher, """
                #!/bin/sh
                [ "$1 $2 $3 $4" = '--mount --propagation private --' ] || exit 1
                shift 4
                exec "$@"
                """);
        Path slirp = root.resolve("SYNTHETIC-slirp");
        Files.writeString(slirp, """
                #!/bin/sh
                [ "$2 $3 $4" = '--disable-host-loopback --enable-sandbox --enable-seccomp' ] || exit 2
                [ "$6 $7" = '--ready-fd=4 --exit-fd=3' ] || exit 3
                printf '1' >&4
                if read -r unexpected <&3; then exit 4; fi
                """);
        assertTrue(launcher.toFile().setExecutable(true));
        assertTrue(slirp.toFile().setExecutable(true));
        var process = new ProcessBuilder(LinuxNamespaceCommands.natArguments(launcher.toString(), slirp.toString(),
                root.resolve("SYNTHETIC-netns"))).start();
        try {
            LinuxNamespaceCommands.readReady(process, "fake slirp never sent readiness");
            assertTrue(process.isAlive());
            process.getOutputStream().close();
            assertTrue(process.waitFor(3, TimeUnit.SECONDS));
            assertEquals(0, process.exitValue());
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }

    @Test @EnabledOnOs(OS.LINUX)
    void workerStdIoKeepsAuthorizationSeparateFromListenerAndEvents() throws Exception {
        String synthetic = """
                printf '{"ip":"10.70.32.2","port":35171,"listener_pid":%s}\n' "$$"
                read -r authorization || exit 2
                [ "$authorization" = 'null' ] || exit 3
                read -r delta || exit 4
                case "$delta" in *10.70.32.3*35172*) ;; *) exit 5 ;; esac
                printf '{"synthetic":true}\n'
                if read -r unexpected; then exit 6; fi
                """;
        var process = new ProcessBuilder("/bin/sh", "-c", synthetic).start();
        var worker = new EasyTierBtWorkerPipe(process, 1000, new ObjectMapper());
        try {
            worker.ready();
            assertEquals("10.70.32.2", worker.ip);
            assertEquals(35171, worker.port);
            int owner = worker.listenerPid;
            assertTrue(worker.ownsListener());
            worker.listenerPid = Math.toIntExact(ProcessHandle.current().pid());
            assertFalse(worker.ownsListener());
            worker.listenerPid = owner;
            assertTrue(worker.events().isEmpty());
            worker.authorize(null);
            worker.send(Map.of("add", List.of(List.of("10.70.32.3", 35172)), "remove", List.of()));
            List<String> reports = List.of();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (reports.isEmpty() && System.nanoTime() < deadline) {
                reports = worker.events();
                if (reports.isEmpty()) Thread.sleep(25);
            }
            assertEquals(List.of("{\"synthetic\":true}"), reports);
        } finally {
            worker.close();
        }
        assertEquals(0, process.exitValue());
    }

    private EasyTierNamespace.Network network(List<String> calls, String endpoint, int owner, String tun, String ports, String mode) {
        var network = service().new Network("SYNTHETIC", "10.70.32.2", root, Map.of(), (args, input, seconds) -> {
            if (input != null) {
                calls.add(input);
                return "";
            }
            if (args.contains("address")) return "[{\"addr_info\":[{\"local\":\"" + tun + "\"}]}]";
            if (args.contains("ss")) return "LISTEN 0 5 " + endpoint + " 0.0.0.0:* users:((\"test\",pid=" + owner + ",fd=4))";
            return """
                    {"nftables": [
                      {"set":{"name":"bt","elem":%s}},
                      {"chain":{"hook":"input","policy":"%s"}},
                      {"chain":{"hook":"forward","policy":"%s"}},
                      {"chain":{"hook":"output","policy":"%s"}}
                    ]}
                    """.formatted(ports, mode, mode, mode);
        });
        network.nat = new StubProcess();
        network.reaper = new StubProcess();
        return network;
    }

    private static EasyTierNamespace service() {
        return new EasyTierNamespace(new EasyTierIsolation(), null, null, new ObjectMapper(), null);
    }

    private static final class StubProcess extends Process {
        boolean alive = true;
        @Override public synchronized boolean isAlive() { return alive; }
        @Override public synchronized void destroy() { alive = false; }
        @Override public synchronized int exitValue() { return alive ? 1 : 0; }
        @Override public int waitFor() { return exitValue(); }
        @Override public InputStream getInputStream() { return new ByteArrayInputStream(new byte[0]); }
        @Override public InputStream getErrorStream() { return getInputStream(); }
        @Override public OutputStream getOutputStream() { return new ByteArrayOutputStream(); }
    }
}
