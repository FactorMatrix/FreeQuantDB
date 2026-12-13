package org.freequantdb.core.torrent;

import com.frostwire.jlibtorrent.AddTorrentParams;
import com.frostwire.jlibtorrent.Address;
import com.frostwire.jlibtorrent.AnnounceEntry;
import com.frostwire.jlibtorrent.Priority;
import com.frostwire.jlibtorrent.SettingsPack;
import com.frostwire.jlibtorrent.TcpEndpoint;
import com.frostwire.jlibtorrent.TorrentFlags;
import com.frostwire.jlibtorrent.TorrentHandle;
import com.frostwire.jlibtorrent.TorrentInfo;
import com.frostwire.jlibtorrent.TorrentStatus;
import com.frostwire.jlibtorrent.Vectors;
import com.frostwire.jlibtorrent.alerts.*;
import com.frostwire.jlibtorrent.swig.*;
import org.freequantdb.core.management.PeerPolicy;
import org.freequantdb.core.management.SeedingManagement;
import org.freequantdb.core.management.TorrentPolicy;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.*;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;

final class TorrentSession implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(TorrentSession.class.getName());
    static final List<String> PUBLIC_TRACKERS = List.of(
            "udp://tracker.opentrackr.org:1337/announce",
            "https://tracker.zhuqiy.com:443/announce");
    static final List<String> WEBTORRENT_TRACKERS = List.of(
            "wss://tracker.webtorrent.dev", "wss://tracker.openwebtorrent.com", "wss://tracker.novage.com.ua");
    private static final double SEED_LOOKUP_INTERVAL = 45;
    private static final double LOOKUP_RETRY = 15;
    private static final long CLOCK_START = System.nanoTime();

    private final TorrentPolicy policy;
    private final Path configuredRoot;
    private final org.freequantdb.core.storage.WorkerRoot rootGuard;
    private final Path root;
    private final session nativeSession;
    private final alert_ptr_vector nativeAlerts = new alert_ptr_vector();
    private final String overlay;
    private final Map<String, ActiveTorrent> torrents = new LinkedHashMap<>();
    private final Map<String, Boolean> downloading = new ConcurrentHashMap<>();
    private final ResumeDataWriter resumeWriter;
    private final Map<String,Long> resumeRequested = new HashMap<>();
    private final Set<String> resumeWaiting = new LinkedHashSet<>();
    private final Set<String> discardedResume = new HashSet<>();
    private final Set<String> movedSincePoll = new LinkedHashSet<>();

    private boolean discovery;
    private boolean restoreRedundant;
    private int guardCount;
    private double nextSeedLookup;
    private double checkSeedAt;
    private double nextDownloadLookup;
    private double resumeSavedAt;
    private Integer loopbackPort;
    private Map<String, TorrentSessions.SeedFile> lastSeedInventory;
    private int nextSeed;
    private double checkUploadsAt;
    private Integer overlayPort;
    private String lastListenEvent;
    private TorrentSessionPriority priority;
    private boolean closed;

    private record StageMove(Path path, Path sameFileSnapshot, Object fileKey) {}
    record Manifest(String identity, String name, Long size, String magnet) {}
    record Endpoint(String host, int port) {}
    private static final class ActiveTorrent {
        final TorrentHandle handle;
        boolean upload;
        boolean verifying;
        boolean resumeSeed;
        boolean pending;
        boolean guarded;
        boolean flushReady;
        Double flushStarted;
        boolean seedDemand;
        Double lastSeedLookup;
        Double downloadLookupAt;
        StageMove move;
        String error;
        final Map<String, Object> audit = new LinkedHashMap<>();

        ActiveTorrent(TorrentHandle handle) { this.handle = handle; }
    }

    TorrentSession(TorrentPolicy policy, Path root, boolean discovery, String overlay,
                   SettingsPack settings) throws IOException {
        this(policy, root, discovery, overlay, settings, null);
    }

    TorrentSession(TorrentPolicy policy, Path root, boolean discovery, String overlay,
                   SettingsPack settings, ResumeDataWriter.Stage stage) throws IOException {
        this.policy = policy;
        configuredRoot = root.toAbsolutePath().normalize();
        this.root = configuredRoot.toRealPath();
        rootGuard = org.freequantdb.core.storage.WorkerRoot.forNativeSession(this.root);
        resumeWriter = stage == null ? new ResumeDataWriter(rootGuard, rootGuard.managed())
                : new ResumeDataWriter(rootGuard, rootGuard.managed(), stage);
        this.discovery = discovery && overlay == null;
        this.overlay = overlay == null ? null : new Address(overlay).toString();
        var params = new session_params(settings.swig());
        try {
            nativeSession = new session(params);
        } finally {
            params.delete();
            settings.swig().delete();
        }
        try {
            // Keep LAN peers in the same global limiter as all other connections.
            var filter = new ip_filter();
            addRule(filter, "0.0.0.0", "255.255.255.255", 1);
            addRule(filter, "::", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", 1);
            nativeSession.set_peer_class_filter(filter);
            filter.delete();
            if (overlay != null) awaitOverlay();
        } catch (IOException | RuntimeException error) {
            close();
            throw error;
        }
    }

    private static void addRule(ip_filter filter, String first, String last, long mask) {
        filter.add_rule(new Address(first).swig(), new Address(last).swig(), mask);
    }

    private void awaitOverlay() throws IOException {
        double end = now() + 15;
        while (now() < end && overlayPort == null) {
            nativeSession.wait_for_alert_ms(50);
            drainAlerts();
            if (overlayPort == null && nativeSession.is_listening() && nativeSession.listen_port() > 0) {
                confirmBoundOverlay();
            }
        }
        if (overlayPort == null)
            throw new IllegalArgumentException("No confirmed overlay TCP listener on " + overlay + " (port="
                    + nativeSession.listen_port() + ", listening=" + nativeSession.is_listening() + ", configured="
                    + settings().get("listen_interfaces") + ", event=" + lastListenEvent + ")");
    }

    synchronized boolean confirmBoundOverlay() throws IOException {
        int port = nativeSession.listen_port();
        if (!nativeSession.is_listening() || !NativeTcpListener.owns(overlay,port)) return false;
        overlayPort = port;
        if ("127.0.0.1".equals(overlay)) loopbackPort = port;
        return true;
    }

    synchronized boolean awaitListener(int port) {
        double end = now() + 5;
        while (now() < end) {
            if (nativeSession.is_listening() && nativeSession.listen_port() > 0
                    && (port == 0 || nativeSession.listen_port() == port)) return true;
            nativeSession.wait_for_alert_ms(50);
            drainAlerts();
        }
        return false;
    }

    private Path inside(Path child) throws IOException {
        return TorrentSessionFiles.inside(rootGuard.checked(), configuredRoot, child);
    }

    synchronized void add(String identity, Path torrentPath, Path savePath, boolean recheck, boolean upload,
                          String magnet) throws IOException {
        add(identity, torrentPath, savePath, recheck, upload, magnet, null, null);
    }

    private void add(String identity, Path torrentPath, Path savePath, boolean recheck, boolean upload,
                     String magnet, String expectedName, Long expectedSize) throws IOException {
        if (torrents.containsKey(identity)) return;
        try (var info = TorrentSessionFiles.read(inside(torrentPath), identity, expectedName, expectedSize)) {
            if (!info.infoHashV1().toHex().equals(identity))
                throw new IllegalArgumentException("Cached metadata does not match the original info-hash");
            if (!info.infoHashes().hasV1() || info.infoHashes().hasV2() || info.files().numFiles() != 1
                    || info.files().fileFlags(0).and_(com.frostwire.jlibtorrent.FileStorage.FLAG_SYMLINK).nonZero())
                throw new IllegalArgumentException("Daily torrent must contain exactly one v1 file");
            String filename = TorrentSessionFiles.basename(info.files().filePath(0));
            var save = inside(savePath);
            inside(save.resolve(filename));
            var advertised = magnet == null ? null : parseMagnet(identity, magnet);
            try {
                var resume = restore(identity, save, recheck);
                try {
                    var trackers = discoverTrackers(info, resume, advertised);
                    info.clearTrackers();
                    info.setWebSeeds(List.of());
                    // Loading only the original info preserves the identity and keeps
                    // unrelated outer settings from overwriting sanitized resume data.
                    resume.swig().set_ti(info.swig());
                    resume.savePath(save.toString());
                    var renamedFiles = new int_string_map();
                    resume.swig().set_renamed_files(renamedFiles);
                    renamedFiles.delete();
                    prepare(resume, trackers);
                    var flags = resume.flags().and_(TorrentFlags.UPLOAD_MODE.or_(libtorrent.getDefault_dont_download()).inv());
                    resume.flags(upload ? flags.or_(TorrentFlags.UPLOAD_MODE) : flags);
                    resume.filePriorities(new Priority[]{Priority.FOUR});
                    var active = new ActiveTorrent(addNative(resume));
                    active.upload = upload;
                    active.resumeSeed = upload && !recheck;
                    if (upload && discovery && !info.isPrivate()) {
                        active.lastSeedLookup = now();
                        checkSeedAt = 0;
                    }
                    torrents.put(identity, active);
                    if (!upload) downloading.put(identity, true);
                    discardedResume.remove(identity);
                    if (recheck) active.handle.forceRecheck();
                } finally {
                    resume.swig().delete();
                }
            } finally {
                if (advertised != null) advertised.swig().delete();
            }
        }
    }

    synchronized void verifySeed(Manifest entry) throws IOException {
        String id = entry.identity(), name = TorrentSessionFiles.basename(entry.name());
        if (!id.matches("[0-9a-f]{40}")) throw new IllegalArgumentException("Invalid immutable snapshot identity");
        remove(id);
        Path directory = inside(root.resolve(".state/history").resolve(id));
        add(id, directory.resolve(name + ".btmeta"), directory, true, true, entry.magnet(), name, entry.size());
        torrent(id).verifying = true;
    }

    synchronized boolean seedVerified(String id) {
        poll();
        var active = torrent(id);
        if (active.error != null) throw new IllegalArgumentException(active.error);
        var status = readStatus(active.handle);
        try {
            return status.isSeeding();
        } finally {
            status.swig().delete();
        }
    }

    synchronized void finishSeedVerification(String id) {
        var active = torrents.get(id);
        if (active != null) active.verifying = false;
    }

    synchronized void startDownload(Manifest entry) throws IOException {
        String id = entry.identity(), name = TorrentSessionFiles.basename(entry.name());
        if (!id.matches("[0-9a-f]{40}")) throw new IllegalArgumentException("Invalid immutable snapshot identity");
        remove(id);
        Path save = inside(root.resolve(".state/staging").resolve(id));
        Path cached = inside(root.resolve(".state/history").resolve(id).resolve(name + ".btmeta"));
        if (Files.isRegularFile(cached)) add(id, cached, save, false, false, entry.magnet(), name, entry.size());
        else if (entry.magnet() != null && !entry.magnet().isEmpty()) addMagnet(id, entry.magnet(), save);
        else throw new IllegalArgumentException("Package has no magnet link");
    }

    synchronized void addMagnet(String identity, String magnet, Path savePath) throws IOException {
        var params = parseMagnet(identity, magnet);
        try {
            if (torrents.containsKey(identity)) return;
            prepare(params, discoverTrackers(null, params, null));
            params.savePath(inside(savePath).toString());
            params.flags(params.flags().or_(TorrentFlags.UPLOAD_MODE).or_(libtorrent.getDefault_dont_download()));
            if (guardCount == 0) {
                var settings = nativeSession.get_settings();
                restoreRedundant = settings.get_bool(settings_pack.bool_types.close_redundant_connections.swigValue());
                settings.delete();
                if (restoreRedundant) setRedundant(false);
            }
            ++guardCount;
            try {
                var active = new ActiveTorrent(addNative(params));
                active.guarded = true;
                active.pending = true;
                active.audit.put("metadata_validated", false);
                active.audit.put("payload_before_validation", 0);
                torrents.put(identity, active);
                downloading.put(identity, false);
                discardedResume.remove(identity);
            } catch (RuntimeException failure) {
                finishGuard();
                throw failure;
            }
        } finally {
            params.swig().delete();
        }
    }

    private TorrentHandle addNative(AddTorrentParams params) {
        var error = new error_code();
        try {
            var handle = new TorrentHandle(nativeSession.add_torrent(params.swig(), error));
            if (error.failed()) throw new IllegalArgumentException(error.message());
            return handle;
        } finally {
            error.delete();
        }
    }

    private void prepare(AddTorrentParams params, Map<String, Integer> trackers) {
        var flags = params.flags().and_(TorrentFlags.AUTO_MANAGED.or_(TorrentFlags.PAUSED).or_(TorrentFlags.SEED_MODE).inv());
        var disable = TorrentFlags.DISABLE_DHT.or_(TorrentFlags.DISABLE_LSD).or_(TorrentFlags.DISABLE_PEX);
        params.flags(discovery ? flags.and_(disable.inv()) : flags.or_(disable));
        params.urlSeeds(List.of());
        params.peers(List.of());
        params.dhtNodes(List.of());
        params.trackers(discovery ? new ArrayList<>(trackers.keySet()) : List.of());
        params.trackerTiers(discovery ? new ArrayList<>(trackers.values()) : List.of());
    }

    private static AddTorrentParams parseMagnet(String identity, String magnet) {
        var parsed = MagnetParser.parse(magnet);
        if (!identity.equals(parsed.identity()))
            throw new IllegalArgumentException("Magnet info-hash does not match trusted manifest");
        return AddTorrentParams.parseMagnetUri(parsed.normalized());
    }

    private AddTorrentParams restore(String identity, Path save, boolean recheck) throws IOException {
        if (!recheck) {
            var path = resumePath(identity);
            var queued = resumeWriter.latest(identity);
            if (queued != null || Files.isRegularFile(path)) {
                try {
                    var saved = AddTorrentParams.readResumeData(queued == null ? Files.readAllBytes(path) : queued);
                    if (saved.getInfoHashes().hasV1() && saved.getInfoHashes().getV1().toHex().equals(identity)
                            && Path.of(saved.savePath()).equals(save)) return saved;
                    saved.swig().delete();
                } catch (RuntimeException | IOException error) {
                    LOG.log(Level.WARNING, "Ignoring invalid resume metadata for " + identity, error);
                }
            }
        }
        return new AddTorrentParams();
    }

    private Map<String, Integer> discoverTrackers(TorrentInfo info, AddTorrentParams current, AddTorrentParams declared) {
        return discoverTrackers(info, current, declared, discovery, libtorrent.webtorrent_supported());
    }

    static Map<String, Integer> discoverTrackers(TorrentInfo info, AddTorrentParams current,
                                                 AddTorrentParams declared, boolean discovery, boolean webtorrent) {
        var trackers = new LinkedHashMap<String, Integer>();
        if (info != null) info.trackers().forEach(tracker -> trackers.put(tracker.url(), tracker.tier()));
        boolean privateTorrent = info != null && info.isPrivate();
        if (privateTorrent || declared != null && !declared.trackers().isEmpty()) {
            if (declared != null) addTrackers(trackers, declared, false);
        } else {
            addTrackers(trackers, current, true);
        }
        if (privateTorrent || !discovery) return trackers;

        List<String> defaults = new ArrayList<>(PUBLIC_TRACKERS);
        if (webtorrent) defaults.addAll(WEBTORRENT_TRACKERS);
        if (trackers.isEmpty() || trackers.keySet().containsAll(PUBLIC_TRACKERS) && defaults.containsAll(trackers.keySet())) {
            int tier = trackers.values().stream().max(Integer::compareTo).orElse(-1) + 1;
            for (String tracker : defaults) {
                if (!trackers.containsKey(tracker)) trackers.put(tracker, tier++);
            }
        }
        return trackers;
    }

    private static void addTrackers(Map<String, Integer> trackers, AddTorrentParams source, boolean override) {
        var urls = source.trackers();
        var tiers = source.trackerTiers();
        for (int index = 0; index < urls.size(); index++) {
            int tier = index < tiers.size() ? tiers.get(index) : 0;
            if (override) trackers.put(urls.get(index), tier);
            else trackers.putIfAbsent(urls.get(index), tier);
        }
    }

    synchronized boolean acceptMetadata(Manifest manifest) throws IOException {
        var active = torrent(manifest.identity());
        var status = readStatus(active.handle);
        if (!status.hasMetadata()) {
            status.swig().delete();
            return false;
        }
        try (var info = active.handle.torrentFile()) {
            long downloaded = Math.max(status.totalPayloadDownload(), status.allTimeDownload());
            active.audit.put("payload_before_validation", downloaded);
            var decision = (Map<?, ?>) policy.handle("bt.metadata_guard", Map.of(
                    "downloaded", downloaded, "private", info.isPrivate(), "guarded", active.guarded));
            var bytes = info.bencode();
            int metadataBytes = TorrentSessionFiles.validate(info, bytes, manifest.identity(), manifest.name(), manifest.size());
            long knownSize = info.files().fileSize(0);
            Path save = inside(Path.of(status.swig().getSave_path()));
            inside(save.resolve(manifest.name()));
            var target = inside(root.resolve(".state/history").resolve(manifest.identity())
                    .resolve(TorrentSessionFiles.basename(manifest.name()) + ".btmeta"));

            List<AnnounceEntry> trackers = active.handle.trackers();
            if (Boolean.TRUE.equals(decision.get("restrict_trackers"))) {
                var declared = parseMagnet(manifest.identity(), manifest.magnet());
                try {
                    var urls = Set.copyOf(declared.trackers());
                    trackers = trackers.stream().filter(tracker -> urls.contains(tracker.url())).toList();
                } finally {
                    declared.swig().delete();
                }
            }

            try (var cached = new TorrentInfo(bytes)) {
                cached.clearTrackers();
                cached.setWebSeeds(List.of());
                trackers.stream().sorted(Comparator.comparingInt(AnnounceEntry::tier))
                        .forEach(tracker -> cached.addTracker(tracker.url(), tracker.tier()));
                try {
                    TorrentSessionFiles.write(target, cached.bencode(), true);
                } catch (FileAlreadyExistsException alreadyCached) {
                    try (var existing = TorrentSessionFiles.read(target)) {
                        TorrentSessionFiles.validate(existing, existing.bencode(), manifest.identity(), manifest.name(), manifest.size());
                    }
                }
            }

            if (Boolean.TRUE.equals(decision.get("keep_connection"))) {
                active.handle.prioritizeFiles(new Priority[]{Priority.FOUR});
                active.handle.unsetFlags(libtorrent.getDefault_dont_download().or_(TorrentFlags.UPLOAD_MODE));
                active.pending = false;
                downloading.put(manifest.identity(), true);
            } else {
                remove(manifest.identity());
                add(manifest.identity(), target, save, false, false, manifest.magnet());
            }
            var audit = torrent(manifest.identity()).audit;
            audit.put("payload_before_validation", downloaded);
            audit.put("metadata_validated", true);
            audit.put("metadata_bytes", metadataBytes);
            audit.put("native_size", knownSize);
            return true;
        } catch (RuntimeException | IOException error) {
            releaseGuard(active);
            throw error;
        } finally {
            status.swig().delete();
        }
    }

    private void setRedundant(boolean enabled) {
        var settings = new settings_pack();
        try {
            settings.set_bool(settings_pack.bool_types.close_redundant_connections.swigValue(), enabled);
            nativeSession.apply_settings(settings);
        } finally {
            settings.delete();
        }
    }

    private void finishGuard() {
        if (--guardCount == 0 && restoreRedundant) {
            setRedundant(true);
            restoreRedundant = false;
        }
    }

    private void releaseGuard(ActiveTorrent active) {
        if (!active.guarded) return;
        active.guarded = false;
        finishGuard();
    }

    boolean moving(String identity) {
        var active = torrents.get(identity);
        return active != null && active.move != null;
    }

    synchronized void remove(String identity) { remove(identity, true); }

    synchronized void remove(String identity, boolean preserveResume) {
        if (!preserveResume) {
            discardedResume.add(identity);
            resumeRequested.remove(identity);
            resumeWaiting.remove(identity);
            resumeWriter.discard(identity);
        }
        var active = torrents.remove(identity);
        downloading.remove(identity);
        if (active == null) return;
        if (active.handle.isValid()) {
            if (preserveResume && resumable(active)) requestResume(identity, active.handle, false);
            nativeSession.remove_torrent(active.handle.swig());
        }
        active.handle.swig().delete();
        releaseGuard(active);
        releaseStaging(identity, active);
        checkSeedAt = 0;
    }

    synchronized boolean flushed(String identity) {
        var active = torrent(identity);
        if (active.flushReady) return true;
        if (active.flushStarted == null) {
            active.handle.flushCache();
            active.flushStarted = now();
        } else if (now() - active.flushStarted > 60) {
            throw new IllegalArgumentException("Timed out waiting for completed torrent data to flush");
        }
        return false;
    }

    synchronized void promote(String identity, Path from, Path to) throws IOException {
        var active = torrent(identity);
        Path source = inside(from);
        Path finalPath = inside(to);
        boolean publicSwarm;
        try (var info = active.handle.torrentFile()) {
            String filename = TorrentSessionFiles.basename(info.files().filePath(0));
            Path current = Path.of(active.handle.savePath()).resolve(filename).normalize();
            Path history = root.resolve(".state/history").resolve(identity).resolve(filename);
            if (!source.equals(current) || !finalPath.equals(history))
                throw new IllegalArgumentException("Snapshot does not match the active torrent paths");
            publicSwarm = !info.isPrivate();
        }
        var attributes = Files.readAttributes(source, BasicFileAttributes.class);
        boolean sameFile = Files.isSameFile(source, finalPath);
        var flags = sameFile ? move_flags_t.reset_save_path_unchecked : move_flags_t.reset_save_path;
        active.handle.setFlags(TorrentFlags.UPLOAD_MODE);
        active.handle.swig().move_storage(finalPath.getParent().toString(), flags);
        active.move = new StageMove(source, sameFile ? finalPath : null, attributes.fileKey());
        active.upload = true;
        downloading.remove(identity);
        active.resumeSeed = true;
        active.flushReady = false;
        if (discovery && publicSwarm) {
            active.lastSeedLookup = now() - SEED_LOOKUP_INTERVAL;
            checkSeedAt = 0;
        }
        active.downloadLookupAt = null;
    }

    private void releaseStaging(String identity, ActiveTorrent active) {
        var move = active.move;
        active.move = null;
        if (move == null || !rootGuard.available() || !Files.exists(move.path())) return;
        try {
            var attributes = Files.readAttributes(move.path(), BasicFileAttributes.class);
            boolean same = move.fileKey() != null ? move.fileKey().equals(attributes.fileKey())
                    : move.sameFileSnapshot() != null && Files.isSameFile(move.path(), move.sameFileSnapshot());
            if (same) Files.deleteIfExists(move.path());
        } catch (IOException error) {
            LOG.log(Level.WARNING, "Could not remove completed staging file for " + identity, error);
        }
    }

    synchronized void connect(List<Endpoint> peers) {
        if (!discovery && peers.isEmpty()) return;
        double now = now();
        if (discovery) refreshSeeds(now);
        List<Map<String, Object>> observations = new ArrayList<>();
        observe(active -> !active.upload, (row, status) -> {
            var active = row.getValue();
            var facts = new LinkedHashMap<String, Object>();
            facts.put("id", row.getKey());
            facts.put("seeding", status.isSeeding());
            facts.put("metadata_pending", active.pending);
            facts.put("has_metadata", status.hasMetadata());
            facts.put("peers", status.numPeers());
            facts.put("retry_at", active.downloadLookupAt);
            observations.add(facts);
        });
        if (observations.isEmpty()) return;
        var decision = (Map<?, ?>) policy.handle("bt.download_lookup", Map.of(
                "now", now, "retry", LOOKUP_RETRY, "next", nextDownloadLookup, "discovery", discovery, "rows", observations));
        ((Map<?, ?>) decision.get("retries")).forEach((identity, stamp) ->
                torrent((String) identity).downloadLookupAt = ((Number) stamp).doubleValue());
        var endpoints = peers.stream().map(peer -> new TcpEndpoint(peer.host(), peer.port())).toList();
        for (Object identity : (List<?>) decision.get("connect")) {
            var handle = torrent((String) identity).handle;
            for (var endpoint : endpoints) handle.connectPeer(endpoint);
        }
        if (decision.get("announce") instanceof String identity) {
            var active = torrent(identity);
            active.handle.forceDHTAnnounce();
            active.downloadLookupAt = now + LOOKUP_RETRY;
            nextDownloadLookup = now + 2;
        }
    }

    private void refreshSeeds(double now) {
        if (now < Math.max(nextSeedLookup, checkSeedAt)) return;
        List<Map<String, Object>> observations = new ArrayList<>();
        torrents.forEach((identity, active) -> {
            if (active.lastSeedLookup != null)
                observations.add(Map.of("id", identity, "last", active.lastSeedLookup, "demand", active.seedDemand));
        });
        if (observations.isEmpty()) return;
        var decision = (Map<?, ?>) policy.handle("bt.seed_lookup", Map.of(
                "rows", observations, "now", now, "idle", SEED_LOOKUP_INTERVAL, "retry", LOOKUP_RETRY));
        if (!(decision.get("selected") instanceof String identity)) {
            checkSeedAt = decision.get("check_at") instanceof Number stamp ? stamp.doubleValue() : 0;
            return;
        }
        nextSeedLookup = now + 1;
        checkSeedAt = 0;
        var active = torrent(identity);
        active.lastSeedLookup = now;
        boolean demanded = active.seedDemand;
        active.seedDemand = false;
        var status = readStatus(active.handle);
        try {
            if (status.isSeeding() && (demanded || status.numPeers() == 0)) active.handle.forceDHTAnnounce();
        } finally {
            status.swig().delete();
        }
    }

    synchronized void poll() {
        drainAlerts();
        dispatchResumes();
        if (guardCount > 0) {
            observe(active -> active.guarded && !active.pending, (row, status) -> {
                if (status.totalWanted() > 0 && (status.state() == TorrentStatus.State.DOWNLOADING || status.isSeeding()))
                    releaseGuard(row.getValue());
            });
        }
        if (now() - resumeSavedAt > 5) {
            saveResume(true);
            resumeSavedAt = now();
        }
    }

    private void drainAlerts() {
        nativeSession.pop_alerts(nativeAlerts);
        for (var base : nativeAlerts) {
            var alert = Alerts.cast(base);
            if (overlay != null && alert instanceof ListenSucceededAlert listen)
                lastListenEvent = listen.socketType() + " " + listen.address() + ":" + listen.port();
            if (alert instanceof ListenSucceededAlert listen && listen.socketType() == SocketType.TCP) {
                var ip = listen.address().toString();
                if (ip.equals("127.0.0.1") || ip.equals("0.0.0.0")) loopbackPort = listen.port();
                if (ip.equals(overlay) && listen.port() > 0) overlayPort = listen.port();
            } else if (alert instanceof ListenFailedAlert listen && listen.socketType() == SocketType.TCP) {
                if (overlay != null && overlayPort == null)
                    throw new IllegalArgumentException("Could not bind the overlay TCP listener to " + overlay + ": " + listen.message());
                if (Objects.equals(loopbackPort, listen.port())) loopbackPort = null;
            } else if (alert instanceof DhtBootstrapAlert) {
                double due = now() - SEED_LOOKUP_INTERVAL;
                torrents.values().forEach(active -> { if (active.lastSeedLookup != null) active.lastSeedLookup = due; });
                checkSeedAt = 0;
            } else if (alert instanceof DhtGetPeersAlert peers) {
                seedDemand(peers.infoHash().toHex());
            } else if (alert instanceof DhtAnnounceAlert announce) {
                seedDemand(announce.infoHash().toHex());
            } else if (alert instanceof SaveResumeDataFailedAlert failed) {
                var handle = failed.handle();
                if (handle.isValid()) resumeRequested.remove(handle.infoHashes().getV1().toHex(), handle.id());
                else resumeRequested.values().remove(handle.id());
            } else if (alert instanceof SaveResumeDataAlert resume) {
                saveResumeAlert(resume);
            } else if (alert instanceof TorrentAlert<?> torrentAlert) {
                torrentAlert(torrentAlert);
            }
        }
    }

    private void seedDemand(String identity) {
        var active = torrents.get(identity);
        if (active != null && active.lastSeedLookup != null) {
            active.seedDemand = true;
            checkSeedAt = 0;
        }
    }

    private void saveResumeAlert(SaveResumeDataAlert alert) {
        var params = alert.params();
        String identity = params.getInfoHashes().getV1().toHex();
        resumeRequested.remove(identity, alert.handle().id());
        var active = torrents.get(identity);
        if (discardedResume.contains(identity) || active != null && active.handle.id() != alert.handle().id()) return;
        // The SWIG alert is valid only until pop_alerts() runs again. Copy its native payload here;
        // coalescing, duplicate detection, file sync and atomic installation all run on the disk worker.
        var bytes = Vectors.byte_vector2bytesAndDelete(libtorrent.write_resume_data_buf_ex(params.swig()));
        resumeWriter.offer(identity,bytes);
    }

    private void torrentAlert(TorrentAlert<?> alert) {
        AlertType type = alert.type();
        if (type != AlertType.CACHE_FLUSHED && type != AlertType.STORAGE_MOVED && type != AlertType.TORRENT_ERROR
                && type != AlertType.FILE_ERROR && type != AlertType.STORAGE_MOVED_FAILED) return;
        var handle = alert.handle();
        if (!handle.isValid()) return;
        String identity = handle.infoHashes().getV1().toHex();
        var active = torrents.get(identity);
        if (active == null || active.handle.id() != handle.id()) return;
        switch (type) {
            case CACHE_FLUSHED -> {
                if (active.flushStarted != null) {
                    active.flushStarted = null;
                    active.flushReady = true;
                }
            }
            case STORAGE_MOVED -> {
                if (active.move != null) {
                    releaseStaging(identity, active);
                    movedSincePoll.add(identity);
                    requestResume(identity, handle, true);
                }
            }
            default -> {
                active.error = alert.message();
                LOG.warning(active.error);
            }
        }
    }

    synchronized void saveResume(boolean modified) {
        int slots = resumeWriter.capacity() - resumeRequested.size();
        if (modified && slots <= 0) return;
        observe(TorrentSession::resumable, (row,status) -> {
            if (status.needSaveResume() && !resumeRequested.containsKey(row.getKey())) resumeWaiting.add(row.getKey());
        });
        dispatchResumes();
    }

    private void dispatchResumes() {
        if (resumeWaiting.isEmpty()) return;
        int slots = resumeWriter.capacity() - resumeRequested.size();
        var waiting = resumeWaiting.iterator();
        while (slots > 0 && waiting.hasNext()) {
            var id = waiting.next();
            waiting.remove();
            var active = torrents.get(id);
            if (active != null && resumable(active) && active.handle.isValid()) {
                requestResume(id, active.handle, false);
                slots--;
            }
        }
    }

    private void requestResume(String id, TorrentHandle handle, boolean force) {
        if (!force && Objects.equals(resumeRequested.get(id), handle.id())) return;
        resumeRequested.put(id, handle.id());
        if (force) handle.saveResumeData();
        else handle.saveResumeData(TorrentHandle.ONLY_IF_MODIFIED);
    }

    private static boolean resumable(ActiveTorrent active) {
        return (!active.upload || active.resumeSeed) && !active.pending && active.move == null;
    }

    private Path resumePath(String identity) throws IOException {
        return inside(root.resolve(".state/state").resolve(identity + ".fastresume"));
    }

    synchronized Map<String, Object> snapshot(boolean includeStatus) {
        var rows = new LinkedHashMap<String, Map<String, Object>>();
        torrents.forEach((identity, active) -> {
            var row = new LinkedHashMap<String, Object>();
            row.put("upload", active.upload);
            row.put("moving", active.move != null);
            row.put("metadata_pending", active.pending);
            row.put("error", active.error);
            row.put("flush_ready", active.flushReady);
            row.put("audit", Map.copyOf(active.audit));
            rows.put(identity, row);
        });
        if (includeStatus) observe(active -> true, (row, status) -> rows.get(row.getKey()).put("status", statusView(status)));
        var result = listener();
        result.put("torrents", rows);
        return result;
    }

    synchronized Map<String, Object> reconcileSeeds(Map<String, TorrentSessions.SeedFile> wanted, List<String> order,
                                                    Set<String> verifying, Set<String> blocked, boolean automatic) {
        var removed = new LinkedHashSet<String>();
        var rejected = new LinkedHashMap<String, String>();
        double now = now();
        boolean changed = lastSeedInventory != wanted;
        if (changed) {
            nextSeed = 0;
            lastSeedInventory = wanted;
        }
        if (changed || now >= checkUploadsAt) {
            inspectUploads(wanted, verifying, removed, rejected);
            removed.forEach(this::remove);
            checkUploadsAt = now + 2;
        }
        var added = new ArrayList<String>();
        int limit = SeedingManagement.restoreLimit(automatic, wanted.size());
        int attempted = 0;
        while (nextSeed < order.size()) {
            String id = order.get(nextSeed);
            if (torrents.containsKey(id) || blocked.contains(id) || rejected.containsKey(id)) {
                nextSeed++;
                continue;
            }
            if (attempted == limit) break;
            attempted++;
            nextSeed++;
            var seed = wanted.get(id);
            try {
                String name = TorrentSessionFiles.basename(seed.name());
                Path directory = inside(root.resolve(".state/history").resolve(id));
                add(id, directory.resolve(name + ".btmeta"), directory, false, true, seed.magnet(), name, seed.size());
                added.add(id);
            } catch (RuntimeException | IOException error) {
                rejected.put(id, String.valueOf(error.getMessage()));
            }
        }
        boolean pending = nextSeed < order.size();
        if (!pending) nextSeed = 0;
        return Map.of("added", added, "removed", removed, "issues", rejected, "pending", pending);
    }

    private void inspectUploads(Map<String, TorrentSessions.SeedFile> wanted, Set<String> verifying,
                                Set<String> removed, Map<String, String> rejected) {
        torrents.forEach((id, active) -> {
            if (!active.upload || verifying.contains(id)) return;
            if (!wanted.containsKey(id)) removed.add(id);
            else if (active.move == null && !active.handle.isValid()) {
                rejected.put(id, "本地文件未通过 BT 分片检查。");
                removed.add(id);
            }
        });
        observe(active -> active.upload && active.move == null, (row, status) -> {
            String id = row.getKey();
            if (verifying.contains(id) || !wanted.containsKey(id) || status.isSeeding()) return;
            switch (status.state().name()) {
                case "CHECKING_FILES", "CHECKING_RESUME_DATA", "QUEUED_FOR_CHECKING" -> {}
                default -> {
                    rejected.put(id, "本地文件未通过 BT 分片检查。");
                    removed.add(id);
                }
            }
        });
    }

    boolean rootedAt(Path expected) {
        return root.equals(expected) || configuredRoot.equals(expected);
    }

    void downloadIdentities(Set<String> result, boolean payloadOnly) {
        downloading.forEach((identity, accepted) -> {
            if (!payloadOnly || accepted) result.add(identity);
        });
    }

    synchronized Map<String, Object> pollSnapshot(boolean includeDownloads) {
        poll();
        return collectChanges(includeDownloads);
    }

    synchronized Map<String, Object> collectChanges(boolean includeDownloads) {
        var result = listener();
        var errors = new LinkedHashMap<String, String>();
        torrents.forEach((identity, active) -> {
            if (active.error == null || active.verifying) return;
            errors.put(identity, active.error);
            active.error = null;
        });
        var downloads = new LinkedHashMap<String, Object>();
        if (includeDownloads) observe(active -> !active.upload, (row, status) -> downloads.put(row.getKey(), statusView(status)));
        result.put("downloads", downloads);
        result.put("errors", errors);
        result.put("moved", List.copyOf(movedSincePoll));
        movedSincePoll.clear();
        return result;
    }

    synchronized Integer seedingPort() {
        if (loopbackPort == null || !nativeSession.is_listening()) return null;
        for (var item : torrents.values()) {
            if (!item.upload || !item.handle.isValid()) continue;
            var status = readStatus(item.handle);
            try {
                if (status.isSeeding()) return loopbackPort;
            } finally {
                status.swig().delete();
            }
        }
        return null;
    }

    private static Map<String, Object> transferView(String id, TorrentStatus state) {
        return Map.of("id", id, "seeding", state.isSeeding(), "progress", state.progress(),
                "peers", state.numPeers(), "upload_rate", state.uploadRate(), "download_rate", state.downloadRate(),
                "uploaded", Math.max(state.allTimeUpload(), state.totalPayloadUpload()));
    }

    synchronized List<Map<String, Object>> transferStatus() {
        var result = new ArrayList<Map<String, Object>>(torrents.size());
        observe(active -> true, (row, state) -> result.add(transferView(row.getKey(), state)));
        return result;
    }

    static final class SeedActivity {
        private final Set<String> eligible;
        private boolean seeding, uploading, connected;

        SeedActivity(Set<String> eligible) { this.eligible = eligible; }

        void observe(String id, boolean moving, boolean isSeeding, int rate, int peers) {
            if (!isSeeding || moving || !eligible.contains(id)) return;
            seeding = true;
            uploading |= rate > 0;
            connected |= peers > 0;
        }

        Map<String, Boolean> result() {
            return Map.of("seeding", seeding, "uploading", uploading, "connected", connected);
        }
    }

    synchronized Map<String, Object> seedStatus(Set<String> wanted, boolean withTransfers) {
        var activity = new SeedActivity(wanted);
        var transfers = new ArrayList<Map<String, Object>>(withTransfers ? torrents.size() : 0);
        if (withTransfers || !wanted.isEmpty()) observe(active -> true, (row, state) -> {
            if (withTransfers) transfers.add(transferView(row.getKey(), state));
            activity.observe(row.getKey(), row.getValue().move != null, state.isSeeding(), state.uploadRate(), state.numPeers());
        });
        return Map.of("transfers", transfers, "observed", activity.result());
    }

    synchronized Map<String, Object> listener() {
        var result = new LinkedHashMap<String, Object>();
        result.put("pid", ProcessHandle.current().pid());
        result.put("listening", nativeSession.is_listening());
        result.put("listen_port", nativeSession.listen_port());
        result.put("loopback_tcp_port", loopbackPort);
        if (overlayPort != null) {
            if (!nativeSession.is_listening() || nativeSession.listen_port() != overlayPort)
                throw new IllegalArgumentException("The confirmed overlay TCP listener has changed");
            result.put("overlay_endpoint", List.of(overlay, overlayPort));
        }
        return result;
    }

    synchronized Map<String, Object> status(String identity) { return status(torrent(identity).handle); }

    synchronized Map<String, Object> statuses(List<?> requested) {
        var selection = requested == null ? null : new HashSet<ActiveTorrent>();
        if (selection != null) {
            for (Object identity : requested) {
                var active = torrents.get(identity);
                if (active != null) selection.add(active);
            }
        }
        var result = new LinkedHashMap<String, Object>();
        observe(active -> selection == null || selection.contains(active),
                (row, status) -> result.put(row.getKey(), statusView(status)));
        return result;
    }

    synchronized Map<String, Map<String, Object>> downloadStatuses(Set<?> verifying) {
        var result = new LinkedHashMap<String, Map<String, Object>>();
        observe(active -> !active.upload, (row, status) -> {
            if (!verifying.contains(row.getKey())) result.put(row.getKey(), statusView(status));
        });
        return result;
    }

    Set<String> metadataLookups() {
        var ids = new HashSet<String>();
        downloading.forEach((id, accepted) -> { if (!accepted) ids.add(id); });
        return ids;
    }

    boolean pending(String id) { return torrent(id).pending; }
    boolean valid(String id) {
        var active = torrents.get(id);
        return active != null && active.handle.isValid();
    }

    synchronized Map<String, Object> metadataAudit(String identity) { return Map.copyOf(torrent(identity).audit); }

    synchronized Path completedFile(Manifest manifest) throws IOException {
        var active = torrent(manifest.identity());
        var save = inside(Path.of(active.handle.savePath()));
        if (!save.equals(root.resolve(".state/staging").resolve(manifest.identity())))
            throw new IllegalArgumentException("Completed torrent is outside its download staging directory");
        return inside(save.resolve(manifest.name()));
    }

    synchronized long validateCompleted(Manifest manifest) {
        var active = torrent(manifest.identity());
        if (active.pending || !active.flushReady)
            throw new IllegalArgumentException("Torrent storage is not ready to publish");
        try (var info = active.handle.torrentFile()) {
            TorrentSessionFiles.validate(info, info.bencode(), manifest.identity(), manifest.name(), manifest.size());
            return info.files().fileSize(0);
        }
    }
    private static Map<String, Object> status(TorrentHandle handle) {
        var status = readStatus(handle);
        try {
            return statusView(status);
        } finally {
            status.swig().delete();
        }
    }

    private static Map<String, Object> statusView(TorrentStatus status) {
        return Map.ofEntries(
                Map.entry("has_metadata", status.hasMetadata()), Map.entry("is_seeding", status.isSeeding()),
                Map.entry("num_peers", status.numPeers()), Map.entry("progress", status.progress()),
                Map.entry("total_wanted", status.totalWanted()), Map.entry("all_time_upload", status.allTimeUpload()),
                Map.entry("all_time_download", status.allTimeDownload()),
                Map.entry("total_payload_upload", status.totalPayloadUpload()),
                Map.entry("total_payload_download", status.totalPayloadDownload()),
                Map.entry("state", status.state().name()), Map.entry("save_path", status.swig().getSave_path()),
                Map.entry("upload_rate", status.uploadRate()), Map.entry("download_rate", status.downloadRate()),
                Map.entry("download_payload_rate", status.downloadPayloadRate()));
    }

    private void observe(Predicate<ActiveTorrent> filter,
                         BiConsumer<Map.Entry<String, ActiveTorrent>, TorrentStatus> consumer) {
        var rows = new ArrayList<Map.Entry<String, ActiveTorrent>>();
        var vector = new torrent_status_vector();
        var slot = new torrent_status();
        try {
            for (var row : torrents.entrySet()) {
                var active = row.getValue();
                if (!filter.test(active) || !active.handle.isValid()) continue;
                rows.add(row);
                slot.setHandle(active.handle.swig());
                vector.add(slot);
            }
            if (!rows.isEmpty()) nativeSession.refresh_torrent_status(vector, TorrentHandle.QUERY_SAVE_PATH);
            for (int index = 0; index < rows.size(); index++)
                consumer.accept(rows.get(index), new TorrentStatus(vector.get(index)));
        } finally {
            slot.delete();
            vector.delete();
        }
    }

    private static TorrentStatus readStatus(TorrentHandle handle) {
        return handle.status(TorrentHandle.QUERY_SAVE_PATH);
    }

    synchronized byte[] metadata(String identity) {
        try (var info = torrent(identity).handle.torrentFile()) { return info.bencode(); }
    }

    synchronized void connectPeer(String identity, Endpoint endpoint) {
        torrent(identity).handle.connectPeer(new TcpEndpoint(endpoint.host(), endpoint.port()));
    }

    synchronized void addDhtNode(Endpoint endpoint) {
        if (overlay != null) throw new IllegalArgumentException("Overlay discovery is disabled");
        var pair = new string_int_pair(endpoint.host(), endpoint.port());
        try {
            nativeSession.add_dht_node(pair);
        } finally {
            pair.delete();
        }
    }

    synchronized Map<String, Object> settings() {
        var values = nativeSession.get_settings();
        try { return TorrentSessionSettings.view(new SettingsPack(values)); }
        finally { values.delete(); }
    }

    synchronized void apply(Map<String, Object> values, Boolean discovery) {
        var settings = TorrentSessionSettings.updates(values, overlay != null);
        try {
            if (values.containsKey("listen_interfaces")) loopbackPort = null;
            nativeSession.apply_settings(settings.swig());
            if (discovery != null) this.discovery = overlay == null && discovery;
        } finally {
            settings.swig().delete();
        }
    }

    synchronized Map<String, Object> configurePriority(PeerPolicy policy, List<?> rules) {
        if (priority == null) priority = new TorrentSessionPriority(policy, nativeSession, this::connectedHandles);
        return priority.apply(rules);
    }

    synchronized Map<String, Object> priorityStatus() {
        if (priority == null) throw new IllegalArgumentException("Peer-class settings have not been initialized");
        return priority.view();
    }

    private Map<String, TorrentHandle> connectedHandles() {
        var connected = new LinkedHashMap<String, TorrentHandle>();
        observe(active -> true, (row, status) -> {
            if (status.numPeers() > 0) connected.put(row.getKey(), row.getValue().handle);
        });
        return connected;
    }

    private ActiveTorrent torrent(String identity) {
        var active = torrents.get(identity);
        if (active == null) throw new IllegalArgumentException("Torrent is not active");
        return active;
    }

    private static double now() { return (System.nanoTime() - CLOCK_START) / 1_000_000_000.0; }

    @Override public synchronized void close() {
        if (closed) return;
        closed = true;
        downloading.clear();
        try {
            if (rootGuard.available()) {
                saveResume(false);
                double nativeDeadline = now() + 5;
                while ((!resumeRequested.isEmpty() || !resumeWaiting.isEmpty()) && rootGuard.available()) {
                    nativeSession.wait_for_alert_ms(50);
                    int inflight = resumeRequested.size();
                    drainAlerts();
                    if (resumeRequested.size() < inflight || resumeRequested.isEmpty()) nativeDeadline = now() + 5;
                    else if (now() > nativeDeadline) {
                        LOG.warning("Timed out waiting for " + resumeRequested.size() + " native resume replies");
                        resumeRequested.clear();
                        nativeDeadline = now() + 5;
                    }
                    dispatchResumes();
                }
            }
        } finally {
            try {
                if (priority != null) priority.close();
            } finally {
                nativeSession.pause();
                nativeSession.delete();
                nativeAlerts.delete();
                torrents.values().forEach(active -> active.handle.swig().delete());
                torrents.clear();
                resumeWriter.close();
            }
        }
    }
}
