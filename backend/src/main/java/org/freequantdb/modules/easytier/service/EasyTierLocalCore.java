package org.freequantdb.modules.easytier.service;

import org.springframework.stereotype.Component;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Component
final class EasyTierLocalCore {
    private final EasyTierProcess processes;
    private final EasyTierRuntime runtime;
    private final EasyTierConfig config;

    EasyTierLocalCore(EasyTierProcess processes, EasyTierRuntime runtime, EasyTierConfig config) {
        this.processes = processes;
        this.runtime = runtime;
        this.config = config;
    }

    List<Path> binaries(Path cache) throws IOException, InterruptedException {
        var paths = EasyTierProcess.findRuntime();
        return paths.isEmpty() ? runtime.binaries(cache) : paths.stream().map(Path::of).toList();
    }

    static ServerSocket listener() throws IOException {
        var socket = new ServerSocket();
        try {
            socket.setReuseAddress(false);
            socket.bind(new InetSocketAddress("127.0.0.1", 0));
            return socket;
        } catch (IOException problem) {
            socket.close();
            throw problem;
        }
    }

    private record Ports(int proxy, int rpc) {}

    private static Ports ports() throws IOException {
        try (var proxy = listener(); var rpc = listener()) {
            return new Ports(proxy.getLocalPort(), rpc.getLocalPort());
        }
    }

    final class Session implements AutoCloseable {
        final Path cli;
        final int rpc;
        final int proxy;
        final String identity;
        private final Path directory;
        private final Path file;

        Session(List<Path> binaries, Path parent, Map<String, Object> profile, String hostname, boolean client,
                Integer seedPort, Path credentials, String interpreter) throws IOException {
            Ports ports = ports();
            rpc = ports.rpc();
            proxy = ports.proxy();
            cli = binaries.get(1);
            var fields = new LinkedHashMap<String, Object>();
            fields.put("profile", profile);
            fields.put("hostname", hostname);
            fields.put("subnet", profile.get("ipv4_subnet"));
            fields.put("proxy", client ? proxy : null);
            fields.put("seedPort", seedPort);
            fields.put("credentialFile", credentials == null ? null : credentials.toString());
            String text = (String) config.handle("easytier.config_no_tun", fields);
            directory = Files.createTempDirectory(parent, "core-");
            file = directory.resolve("core.toml");
            try {
                EasyTierPrivateFiles.write(file, text.getBytes(StandardCharsets.UTF_8), true);
                identity = processes.start(Map.of("binary", binaries.get(0).toString(), "config", file.toString(),
                        "rpc", rpc, "subnet", profile.get("ipv4_subnet"), "interpreter", interpreter == null ? "" : interpreter));
            } catch (IOException | RuntimeException error) {
                cleanup();
                throw error;
            }
        }

        private void cleanup() throws IOException {
            // The working directory belongs to this core. EasyTier may also create runtime files here.
            try (var paths = Files.walk(directory)) {
                for (Path entry : paths.sorted(java.util.Comparator.reverseOrder()).toList()) Files.deleteIfExists(entry);
            }
        }

        @Override public void close() throws IOException {
            try {
                processes.stop(Map.of("id", identity));
            } finally {
                cleanup();
            }
        }
    }
}
