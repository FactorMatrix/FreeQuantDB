package org.freequantdb.infrastructure.torrent;

import org.freequantdb.modules.download.service.TorrentPolicy;

import com.frostwire.jlibtorrent.TorrentBuilder;
import com.frostwire.jlibtorrent.TorrentInfo;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

/** Executable scale and multi-node gate used by scripts/verify_bt_scale.py. */
public final class BtScaleGate {
    private static final int DEFAULT_COUNT = 20_000;
    private static final int SCOPES = 17;

    private BtScaleGate() {}

    public static void main(String[] args) throws Exception {
        Map<String, String> flags = parseFlags(args);
        String role = flags.getOrDefault("role", "suite");
        if ("node".equals(role)) {
            runNodeWorker(flags);
            return;
        }
        int count = Integer.parseInt(flags.getOrDefault("count", String.valueOf(DEFAULT_COUNT)));
        runLocalSuite(count);
    }

    private static void runLocalSuite(int count) throws Exception {
        Path root = Files.createTempDirectory("fqdb_scale_gate_");
        try {
            Path seedRoot = Files.createDirectory(root.resolve("seed20k"));
            Path histRoot = Files.createDirectories(seedRoot.resolve(".state/history"));
            Path natRoot = Files.createDirectory(root.resolve("natseed"));
            Path natHist = Files.createDirectories(natRoot.resolve(".state/history"));
            Path r1Root = Files.createDirectory(root.resolve("relay1"));
            Path r2Root = Files.createDirectory(root.resolve("relay2"));
            Path dlRoot = Files.createDirectory(root.resolve("dl"));

            String[] scopes = new String[SCOPES];
            for (int s = 0; s < SCOPES; s++) scopes[s] = "cn/stock/s" + s + "/1d";
            var catalog = generatePackages(histRoot, count, scopes);

            // Generate 3 packages on the 1-way NAT seeder (active_seeds=1 -> 2 queued silent seeds).
            var natCatalog = generatePackages(natHist, 3, new String[]{scopes[1]});

            long rssBefore = readVmRssKiB();
            var policy = new TorrentPolicy();
            var dhtOverrides = Map.<String, Object>of(
                    "dht_restrict_routing_ips", false,
                    "dht_restrict_search_ips", false);
            var natOverrides = Map.<String, Object>of(
                    "dht_restrict_routing_ips", false,
                    "dht_restrict_search_ips", false,
                    "enable_incoming_tcp", false,
                    "enable_incoming_utp", false,
                    "active_seeds", 1,
                    "active_limit", 2);

            try (var seeder = new TorrentSession(policy, seedRoot, true, null,
                    TorrentSessionSettings.startup("127.0.0.1:0", true, null, "", 0, 0, 50, NetworkProfile.HOME, dhtOverrides),
                    null, 64, NetworkProfile.HOME, false, 45.0);
                 var natSeed = new TorrentSession(policy, natRoot, true, null,
                    TorrentSessionSettings.startup("127.0.0.5:0", true, null, "", 0, 0, 50, NetworkProfile.HOME, natOverrides),
                    null, 0, NetworkProfile.HOME, false, 0.0);
                 var r1 = new TorrentSession(policy, r1Root, true, null,
                    TorrentSessionSettings.startup("127.0.0.2:0", true, null, "", 0, 0, 50, NetworkProfile.SERVER, dhtOverrides),
                    null, 0, NetworkProfile.SERVER, false, 0.0);
                 var r2 = new TorrentSession(policy, r2Root, true, null,
                    TorrentSessionSettings.startup("127.0.0.3:0", true, null, "", 0, 0, 50, NetworkProfile.SERVER, dhtOverrides),
                    null, 0, NetworkProfile.SERVER, false, 0.0);
                 var dl = new TorrentSession(policy, dlRoot, true, null,
                    TorrentSessionSettings.startup("127.0.0.4:0", true, null, "", 0, 0, 50, NetworkProfile.SERVER, dhtOverrides),
                    null, 0, NetworkProfile.SERVER, false, 0.0)) {

                long loadStart = System.nanoTime();
                for (int i = 0; i < count; i++) {
                    var pkg = catalog.get(i);
                    seeder.add(pkg.id(), pkg.meta(), pkg.dir(), false, true, pkg.magnet(), pkg.scope());
                }
                double loadSec = (System.nanoTime() - loadStart) / 1e9;

                for (var pkg : natCatalog) {
                    natSeed.add(pkg.id(), pkg.meta(), pkg.dir(), false, true, pkg.magnet(), pkg.scope());
                }
                long rssAfterLoad = readVmRssKiB();

                List<TorrentSession> nodes = List.of(seeder, natSeed, r1, r2, dl);
                String[] ips = {"127.0.0.1", "127.0.0.5", "127.0.0.2", "127.0.0.3", "127.0.0.4"};
                for (var n : nodes) {
                    if (!n.awaitListener(0)) throw new IllegalStateException("Listener failed");
                }
                for (int i = 0; i < nodes.size(); i++) {
                    int port = ((Number) nodes.get(i).listener().get("listen_port")).intValue();
                    for (int j = 0; j < nodes.size(); j++) {
                        if (i != j) nodes.get(j).addDhtNode(new TorrentSession.Endpoint(ips[i], port));
                    }
                }
                for (int t = 0; t < 20; t++) {
                    for (var n : nodes) n.poll();
                    Thread.sleep(100);
                }

                // 5-second idle measurement on the 20,000-seed session at 1 Hz poll rate.
                var osBean = (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
                var st0 = seeder.stats();
                long cpu0 = osBean.getProcessCpuTime();
                long wall0 = System.nanoTime();
                long out0 = metric(st0, "dht.dht_messages_out");
                for (int t = 0; t < 5; t++) {
                    for (var n : nodes) n.poll();
                    Thread.sleep(1000);
                }
                long wall1 = System.nanoTime();
                long cpu1 = osBean.getProcessCpuTime();
                var st1 = seeder.stats();
                long out1 = metric(st1, "dht.dht_messages_out");
                double idleSec = (wall1 - wall0) / 1e9;
                double idleCpuPct = 100.0 * (cpu1 - cpu0) / (wall1 - wall0);
                double idlePktPerSec = (out1 - out0) / idleSec;
                long rssAfterIdle = readVmRssKiB();

                // 1) Download oldest silent seed #0 from the 20k node via bare magnet + scope supply rendezvous.
                var oldest = catalog.get(0);
                boolean supplyOk = downloadViaRendezvous(oldest, nodes, dl, dlRoot.resolve(oldest.id()), 15.0);

                // 2) Download silent queued seed #2 from the 1-way NAT seeder via scope demand wakeup.
                var natTarget = natCatalog.get(2);
                boolean natOk = downloadViaRendezvous(natTarget, nodes, dl, dlRoot.resolve(natTarget.id()), 18.0);

                var summary = new LinkedHashMap<String, Object>();
                summary.put("count", count);
                summary.put("cold_load_sec", round2(loadSec));
                summary.put("rss_before_mib", round2(rssBefore / 1024.0));
                summary.put("rss_after_load_mib", round2(rssAfterLoad / 1024.0));
                summary.put("rss_after_idle_mib", round2(rssAfterIdle / 1024.0));
                summary.put("idle_cpu_pct", round2(idleCpuPct));
                summary.put("idle_dht_out_pkt_s", round2(idlePktPerSec));
                summary.put("hot_torrents", st1.get("hot_torrents"));
                summary.put("queued_seeding", metric(st1, "ses.num_queued_seeding_torrents"));
                summary.put("dht_dropped", metric(st1, "dht.dht_messages_out_dropped"));
                summary.put("tracker_sent_bytes", metric(st1, "net.sent_tracker_bytes"));
                summary.put("proc_udp", st1.get("proc_udp"));
                summary.put("proc_udp6", st1.get("proc_udp6"));
                summary.put("fd_sockets", st1.get("fd_sockets"));
                summary.put("nat_reachability", natSeed.stats().get("reachability"));
                summary.put("supply_oldest_ok", supplyOk);
                summary.put("nat_demand_wakeup_ok", natOk);
                System.out.println("SCALE_GATE_JSON:" + toJson(summary));
                if (!supplyOk || !natOk) System.exit(2);
            }
        } finally {
            deleteTree(root);
        }
    }

    /** Standalone interactive node worker used inside isolated Linux network namespaces. */
    private static void runNodeWorker(Map<String, String> flags) throws Exception {
        Path root = Path.of(flags.get("root"));
        Files.createDirectories(root.resolve(".state/history"));
        String listen = flags.getOrDefault("listen", "0.0.0.0:0");
        NetworkProfile profile = NetworkProfile.parse(flags.getOrDefault("profile", "home"));
        int hotSet = Integer.parseInt(flags.getOrDefault("hot_set", String.valueOf(profile.defaultHotSetSize())));
        double probeSeconds = Double.parseDouble(flags.getOrDefault("probe_seconds", String.valueOf(profile.probeSeconds())));
        var overrides = new LinkedHashMap<String, Object>();
        if ("true".equalsIgnoreCase(flags.get("allow_local_dht"))) {
            overrides.put("dht_restrict_routing_ips", false);
            overrides.put("dht_restrict_search_ips", false);
        }
        if ("false".equalsIgnoreCase(flags.get("incoming"))) {
            overrides.put("enable_incoming_tcp", false);
            overrides.put("enable_incoming_utp", false);
        }
        if (flags.containsKey("active_seeds")) {
            overrides.put("active_seeds", Integer.parseInt(flags.get("active_seeds")));
            overrides.put("active_limit", Math.max(2, Integer.parseInt(flags.get("active_seeds"))));
        }
        var policy = new TorrentPolicy();
        var pack = TorrentSessionSettings.startup(listen, true, null, "", 0, 0, 50, profile, overrides);
        try (var session = new TorrentSession(policy, root, true, null, pack, null, hotSet, profile, false, probeSeconds)) {
            if (!session.awaitListener(0)) throw new IllegalStateException("Failed to bind " + listen);
            int port = ((Number) session.listener().get("listen_port")).intValue();
            emit(Map.of("event", "ready", "port", port));

            var reader = new BufferedReader(new InputStreamReader(System.in));
            String line;
            while ((line = reader.readLine()) != null) {
                String[] parts = line.trim().split("\\s+");
                if (parts.length == 0 || parts[0].isEmpty()) continue;
                switch (parts[0]) {
                    case "add_dht" -> {
                        session.addDhtNode(new TorrentSession.Endpoint(parts[1], Integer.parseInt(parts[2])));
                        emit(Map.of("event", "ok"));
                    }
                    case "load_dir" -> {
                        int count = Integer.parseInt(parts[1]);
                        int numScopes = Integer.parseInt(parts[2]);
                        String prefix = parts[3];
                        String[] scopes = new String[numScopes];
                        for (int s = 0; s < numScopes; s++) scopes[s] = prefix + s + "/1d";
                        var pkgs = generatePackages(root.resolve(".state/history"), count, scopes);
                        long t0 = System.nanoTime();
                        for (var pkg : pkgs) {
                            session.add(pkg.id(), pkg.meta(), pkg.dir(), false, true, pkg.magnet(), pkg.scope());
                        }
                        double loadSec = (System.nanoTime() - t0) / 1e9;
                        var first = pkgs.get(0);
                        var last = pkgs.get(pkgs.size() - 1);
                        emit(Map.of("event", "loaded", "load_sec", round2(loadSec),
                                "first_id", first.id(), "first_name", first.name(), "first_scope", first.scope(),
                                "last_id", last.id(), "last_name", last.name(), "last_scope", last.scope()));
                    }
                    case "poll" -> {
                        session.poll();
                        emit(Map.of("event", "ok"));
                    }
                    case "connect" -> {
                        session.poll();
                        session.connect(List.of());
                        emit(Map.of("event", "ok"));
                    }
                    case "start_dl" -> {
                        String id = parts[1];
                        String name = parts[2];
                        String scope = parts[3];
                        String bareMagnet = "magnet:?xt=urn:btih:" + id;
                        session.addMagnet(id, bareMagnet, root.resolve(".state/staging").resolve(id), scope);
                        emit(Map.of("event", "ok", "id", id, "name", name, "scope", scope));
                    }
                    case "check_dl" -> {
                        String id = parts[1];
                        String name = parts[2];
                        String scope = parts[3];
                        session.poll();
                        session.connect(List.of());
                        var st = session.status(id);
                        if (Boolean.TRUE.equals(st.get("has_metadata")) && session.pending(id)) {
                            session.acceptMetadata(new TorrentSession.Manifest(id, name, 4096L, "magnet:?xt=urn:btih:" + id, scope));
                        }
                        st = session.status(id);
                        emit(Map.of("event", "dl_status", "seeding", Boolean.TRUE.equals(st.get("is_seeding")),
                                "peers", st.get("num_peers"), "progress", st.get("progress")));
                    }
                    case "stats" -> {
                        var st = new LinkedHashMap<>(session.stats());
                        st.put("event", "stats");
                        st.put("rss_mib", round2(readVmRssKiB() / 1024.0));
                        st.put("cpu_ns", ((com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean()).getProcessCpuTime());
                        emit(st);
                    }
                    case "exit" -> {
                        emit(Map.of("event", "bye"));
                        return;
                    }
                    default -> throw new IllegalArgumentException("Unknown command: " + parts[0]);
                }
            }
        }
    }

    private record Pkg(String id, String name, Path dir, Path meta, String magnet, String scope) {}

    private static List<Pkg> generatePackages(Path histRoot, int count, String[] scopes) throws Exception {
        var list = new ArrayList<Pkg>(count);
        byte[] sample = new byte[4096];
        new Random(123).nextBytes(sample);
        Path tmp = Files.createTempDirectory("fqdb_gen_");
        try {
            for (int i = 0; i < count; i++) {
                byte[] payload = Arrays.copyOf(sample, 4096);
                payload[0] = (byte) (i & 0xFF);
                payload[1] = (byte) ((i >> 8) & 0xFF);
                payload[2] = (byte) ((i >> 16) & 0xFF);
                payload[3] = (byte) ((i >> 24) & 0xFF);
                String fname = "p" + i + ".parquet";
                Path f = Files.write(tmp.resolve(fname), payload);
                byte[] bencode = new TorrentBuilder().path(f.toFile()).flags(TorrentBuilder.V1_ONLY)
                        .pieceSize(16_384).generate().entry().bencode();
                String id;
                String magnet;
                try (var info = new TorrentInfo(bencode)) {
                    id = info.infoHashV1().toHex();
                    magnet = info.makeMagnetUri();
                }
                Path dir = Files.createDirectories(histRoot.resolve(id));
                Files.move(f, dir.resolve(fname), java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                Path meta = Files.write(dir.resolve(fname + ".btmeta"), bencode);
                list.add(new Pkg(id, fname, dir, meta, magnet, scopes[i % scopes.length]));
            }
        } finally {
            deleteTree(tmp);
        }
        return list;
    }

    private static boolean downloadViaRendezvous(Pkg pkg, List<TorrentSession> nodes, TorrentSession dl,
                                                 Path saveDir, double timeoutSec) throws Exception {
        String bareMagnet = "magnet:?xt=urn:btih:" + pkg.id();
        dl.addMagnet(pkg.id(), bareMagnet, saveDir, pkg.scope());
        boolean accepted = false;
        long deadline = System.nanoTime() + (long) (timeoutSec * 1_000_000_000L);
        while (System.nanoTime() < deadline) {
            for (var n : nodes) n.poll();
            dl.connect(List.of());
            var ds = dl.status(pkg.id());
            if (!accepted && Boolean.TRUE.equals(ds.get("has_metadata"))) {
                accepted = dl.acceptMetadata(new TorrentSession.Manifest(
                        pkg.id(), pkg.name(), 4096L, bareMagnet, pkg.scope()));
            }
            if (accepted && Boolean.TRUE.equals(dl.status(pkg.id()).get("is_seeding"))) return true;
            Thread.sleep(50);
        }
        return false;
    }

    private static long metric(Map<String, Object> stats, String key) {
        @SuppressWarnings("unchecked")
        var metrics = (Map<String, Object>) stats.get("metrics");
        if (metrics == null || !(metrics.get(key) instanceof Number n)) return 0L;
        return n.longValue();
    }

    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    private static long readVmRssKiB() throws IOException {
        for (String line : Files.readAllLines(Path.of("/proc/self/status"))) {
            if (line.startsWith("VmRSS:")) {
                return Long.parseLong(line.trim().split("\\s+")[1]);
            }
        }
        return -1;
    }

    private static Map<String, String> parseFlags(String[] args) {
        var map = new LinkedHashMap<String, String>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].startsWith("--") && i + 1 < args.length) {
                map.put(args[i].substring(2), args[++i]);
            }
        }
        return map;
    }

    private static void emit(Map<String, Object> map) {
        System.out.println(toJson(map));
        System.out.flush();
    }

    private static String toJson(Object value) {
        if (value == null) return "null";
        if (value instanceof Boolean || value instanceof Number) return value.toString();
        if (value instanceof Map<?, ?> map) {
            var sb = new StringBuilder("{");
            boolean first = true;
            for (var e : map.entrySet()) {
                if (!first) sb.append(',');
                first = false;
                sb.append(toJson(String.valueOf(e.getKey()))).append(':').append(toJson(e.getValue()));
            }
            return sb.append('}').toString();
        }
        String text = String.valueOf(value).replace("\\", "\\\\").replace("\"", "\\\"");
        return '"' + text + '"';
    }

    private static void deleteTree(Path root) throws IOException {
        if (!Files.exists(root)) return;
        try (var s = Files.walk(root)) {
            for (Path p : s.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(p);
        }
    }
}
