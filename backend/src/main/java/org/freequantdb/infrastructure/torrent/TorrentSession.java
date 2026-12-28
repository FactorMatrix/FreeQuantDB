package org.freequantdb.infrastructure.torrent;

import org.freequantdb.infrastructure.metainfo.MagnetParser;
import org.freequantdb.infrastructure.metainfo.TorrentValidation;

import org.freequantdb.infrastructure.network.PeerPolicy;

import com.frostwire.jlibtorrent.AddTorrentParams;
import com.frostwire.jlibtorrent.Address;
import com.frostwire.jlibtorrent.AnnounceEntry;
import com.frostwire.jlibtorrent.Priority;
import com.frostwire.jlibtorrent.SessionHandle;
import com.frostwire.jlibtorrent.SettingsPack;
import com.frostwire.jlibtorrent.TcpEndpoint;
import com.frostwire.jlibtorrent.TorrentFlags;
import com.frostwire.jlibtorrent.TorrentHandle;
import com.frostwire.jlibtorrent.TorrentInfo;
import com.frostwire.jlibtorrent.TorrentStatus;
import com.frostwire.jlibtorrent.Vectors;
import com.frostwire.jlibtorrent.alerts.*;
import com.frostwire.jlibtorrent.swig.*;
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

public final class TorrentSession implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(TorrentSession.class.getName());
    static final List<String> PUBLIC_TRACKERS = List.of(
            "udp://tracker.opentrackr.org:1337/announce",
            "https://tracker.zhuqiy.com:443/announce");
    static final List<String> WEBTORRENT_TRACKERS = List.of(
            "wss://tracker.webtorrent.dev", "wss://tracker.openwebtorrent.com", "wss://tracker.novage.com.ua");
    static final int DEFAULT_HOT_SET_SIZE = 64;
    private static final double SEED_LOOKUP_INTERVAL = 45;
    private static final double LOOKUP_RETRY = 15;
    private static final long CLOCK_START = System.nanoTime();

    private final TorrentPolicy policy;
    private final Path configuredRoot;
    private final org.freequantdb.infrastructure.sqlite.WorkerRoot rootGuard;
    private final Path root;
    private final session nativeSession;
    private final SessionHandle sessionHandle;
    private final alert_ptr_vector nativeAlerts = new alert_ptr_vector();
    private final String overlay;
    private NetworkProfile networkProfile;
    private final int hotSetSize;
    private final boolean legacyRotation;
    private final Map<String, ActiveTorrent> torrents = new LinkedHashMap<>();
    private final Set<String> hotSeeds = new LinkedHashSet<>();
    private final Map<String, Integer> scopeSeedCounts = new LinkedHashMap<>();
    private final List<String> seedIds = new ArrayList<>();
    private final Map<String, Integer> seedIndex = new HashMap<>();
    private final Map<String, CachedStatus> cachedStatuses = new LinkedHashMap<>();
    private final Map<String, Boolean> downloading = new ConcurrentHashMap<>();
    private DhtBudget dhtBudget;
    private final SessionStats sessionStats = new SessionStats();
    private final Reachability reachability;
    private final RendezvousLookup rendezvousLookup = new RendezvousLookup();
    private final AnnounceScheduler announceScheduler = new AnnounceScheduler();
    private final ResumeDataWriter resumeWriter;
    private final Map<String,Long> resumeRequested = new HashMap<>();
    private final Set<String> resumeWaiting = new LinkedHashSet<>();
    private final Set<String> needResumeIds = new LinkedHashSet<>();
    private final Set<String> movedSincePoll = new LinkedHashSet<>();

    private boolean discovery;
    private boolean mutableAlertsEnabled;
    private boolean restoreRedundant;
    private int guardCount;
    private long statsReceivedCount;
    private double lastStatsPostedAt;
    private double nextSeedLookup;
    private double checkSeedAt;
    private double nextDownloadLookup;
    private double resumeSavedAt, downloadSavedAt, lastUpdatesPostedAt;
    private Integer loopbackPort;
    private Map<String, TorrentSessions.SeedFile> lastSeedInventory;
    private int nextSeed;
    private double checkUploadsAt;
    private Integer overlayPort;
    private String lastListenEvent;
    private boolean overlayBindFailed;
    private TorrentSessionPriority priority;
    private boolean closed;
    private static final int PEER_HANDSHAKE = peer_info.handshake.or_(peer_info.connecting).to_int();

    record RuntimeSummary(long downloadRate, long uploadRate, int peerConnections,
                          boolean listening, int listenPort,
                          String uploadLimitMode, int effectiveUploadLimit) {
        Map<String, Object> toMap() {
            var out = new LinkedHashMap<String, Object>();
            out.put("download_rate", downloadRate);
            out.put("upload_rate", uploadRate);
            out.put("peer_connections", peerConnections);
            out.put("listening", listening);
            out.put("listen_port", listenPort);
            out.put("upload_limit_mode", uploadLimitMode);
            out.put("effective_upload_limit", effectiveUploadLimit);
            return out;
        }
    }

    private volatile RuntimeSummary runtimeSummary = new RuntimeSummary(0, 0, 0, false, 0, "seeding", 0);

    private record CachedStatus(
            boolean hasMetadata, boolean isSeeding, int numPeers, float progress,
            long totalWanted, long allTimeUpload, long allTimeDownload,
            long totalPayloadUpload, long totalPayloadDownload,
            TorrentStatus.State state, String savePath,
            int uploadRate, int downloadRate, int downloadPayloadRate, boolean needSaveResume) {
        static CachedStatus from(TorrentStatus status) {
            return new CachedStatus(
                    status.hasMetadata(), status.isSeeding(), status.numPeers(), status.progress(),
                    status.totalWanted(), status.allTimeUpload(), status.allTimeDownload(),
                    status.totalPayloadUpload(), status.totalPayloadDownload(),
                    status.state(), status.swig().getSave_path(),
                    status.uploadRate(), status.downloadRate(), status.downloadPayloadRate(),
                    status.needSaveResume());
        }

        Map<String, Object> statusView() {
            return Map.ofEntries(
                    Map.entry("has_metadata", hasMetadata), Map.entry("is_seeding", isSeeding),
                    Map.entry("num_peers", numPeers), Map.entry("progress", progress),
                    Map.entry("total_wanted", totalWanted), Map.entry("all_time_upload", allTimeUpload),
                    Map.entry("all_time_download", allTimeDownload),
                    Map.entry("total_payload_upload", totalPayloadUpload),
                    Map.entry("total_payload_download", totalPayloadDownload),
                    Map.entry("state", state.name()), Map.entry("save_path", savePath),
                    Map.entry("upload_rate", uploadRate), Map.entry("download_rate", downloadRate),
                    Map.entry("download_payload_rate", downloadPayloadRate));
        }

        Map<String, Object> transferView(String id) {
            return Map.of("id", id, "seeding", isSeeding, "progress", progress,
                    "peers", numPeers, "upload_rate", uploadRate, "download_rate", downloadRate,
                    "uploaded", Math.max(allTimeUpload, totalPayloadUpload));
        }
    }

    private record StageMove(Path path, Path sameFileSnapshot, Object fileKey) {}
    public record Manifest(String identity, String name, Long size, String magnet, String scope) {
        public Manifest(String identity, String name, Long size, String magnet) {
            this(identity, name, size, magnet, null);
        }
    }
    record Endpoint(String host, int port) {}
    private static final class ActiveTorrent {
        final TorrentHandle handle;
        String scope;
        String name;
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
        this(policy, root, discovery, overlay, settings, null, DEFAULT_HOT_SET_SIZE,
                overlay != null ? NetworkProfile.OVERLAY : NetworkProfile.HOME, false, -1.0);
    }

    TorrentSession(TorrentPolicy policy, Path root, boolean discovery, String overlay,
                   SettingsPack settings, ResumeDataWriter.Stage stage) throws IOException {
        this(policy, root, discovery, overlay, settings, stage, DEFAULT_HOT_SET_SIZE,
                overlay != null ? NetworkProfile.OVERLAY : NetworkProfile.HOME, false, -1.0);
    }

    TorrentSession(TorrentPolicy policy, Path root, boolean discovery, String overlay,
                   SettingsPack settings, ResumeDataWriter.Stage stage, int hotSetSize) throws IOException {
        this(policy, root, discovery, overlay, settings, stage, hotSetSize,
                overlay != null ? NetworkProfile.OVERLAY : NetworkProfile.HOME, false, -1.0);
    }

    TorrentSession(TorrentPolicy policy, Path root, boolean discovery, String overlay,
                   SettingsPack settings, ResumeDataWriter.Stage stage, int hotSetSize,
                   NetworkProfile profile, boolean legacyRotation, double probeSeconds) throws IOException {
        this.policy = policy;
        this.networkProfile = overlay != null ? NetworkProfile.OVERLAY
                : (profile != null ? profile : NetworkProfile.HOME);
        this.hotSetSize = Math.max(0, hotSetSize);
        this.legacyRotation = legacyRotation;
        this.dhtBudget = this.networkProfile == NetworkProfile.OVERLAY
                ? new DhtBudget(0.0001, 1.0)
                : new DhtBudget(this.networkProfile.dhtBudgetRate(), this.networkProfile.dhtBudgetCapacity());
        configuredRoot = root.toAbsolutePath().normalize();
        this.root = configuredRoot.toRealPath();
        rootGuard = org.freequantdb.infrastructure.sqlite.WorkerRoot.forNativeSession(this.root);
        resumeWriter = stage == null ? new ResumeDataWriter(rootGuard, rootGuard.managed())
                : new ResumeDataWriter(rootGuard, rootGuard.managed(), stage);
        this.discovery = discovery && overlay == null;
        this.overlay = overlay == null ? null : new Address(overlay).toString();
        boolean incomingEnabled = settings.getBoolean(settings_pack.bool_types.enable_incoming_tcp.swigValue())
                || settings.getBoolean(settings_pack.bool_types.enable_incoming_utp.swigValue());
        double effectiveProbe = probeSeconds >= 0 ? probeSeconds : this.networkProfile.probeSeconds();
        this.reachability = new Reachability(overlay != null, this.networkProfile, incomingEnabled, now(), effectiveProbe);
        var params = new session_params(settings.swig());
        try {
            nativeSession = new session(params);
            sessionHandle = new SessionHandle(nativeSession);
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
        int rebinds = 0;
        while (now() < end && overlayPort == null) {
            nativeSession.wait_for_alert_ms(50);
            drainAlerts();
            if (overlayPort == null && nativeSession.is_listening() && nativeSession.listen_port() > 0) {
                confirmBoundOverlay();
            } else if (overlayPort == null && overlayBindFailed && !nativeSession.is_listening()) {
                overlayBindFailed = false;
                if (rebinds++ >= 8) {
                    throw new IllegalArgumentException("Could not bind the overlay TCP listener to " + overlay
                            + ": " + lastListenEvent);
                }
                rebindOverlay();
            }
        }
        if (overlayPort == null)
            throw new IllegalArgumentException("No confirmed overlay TCP listener on " + overlay + " (port="
                    + nativeSession.listen_port() + ", listening=" + nativeSession.is_listening() + ", configured="
                    + settings().get("listen_interfaces") + ", event=" + lastListenEvent + ")");
    }

    private void rebindOverlay() {
        var pack = new settings_pack();
        try {
            var ip = new Address(overlay);
            String endpoint = ip.isV4() ? overlay + ":0" : "[" + overlay + "]:0";
            pack.set_str(settings_pack.string_types.listen_interfaces.swigValue(), endpoint);
            nativeSession.apply_settings(pack);
            nativeSession.reopen_network_sockets();
        } finally {
            pack.delete();
        }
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
        add(identity, torrentPath, savePath, recheck, upload, magnet, null, null, null);
    }

    synchronized void add(String identity, Path torrentPath, Path savePath, boolean recheck, boolean upload,
                          String magnet, String scope) throws IOException {
        add(identity, torrentPath, savePath, recheck, upload, magnet, null, null, scope);
    }

    private void add(String identity, Path torrentPath, Path savePath, boolean recheck, boolean upload,
                     String magnet, String expectedName, Long expectedSize, String scope) throws IOException {
        if (torrents.containsKey(identity)) return;
        try (var info = TorrentSessionFiles.read(inside(torrentPath), identity, expectedName, expectedSize)) {
            if (!info.infoHashV1().toHex().equals(identity))
                throw new IllegalArgumentException("Cached metadata does not match the original info-hash");
            if (!info.infoHashes().hasV1() || info.infoHashes().hasV2() || info.files().numFiles() != 1
                    || info.files().fileFlags(0).and_(com.frostwire.jlibtorrent.FileStorage.FLAG_SYMLINK).nonZero())
                throw new IllegalArgumentException("Daily torrent must contain exactly one v1 file");
            String filename = TorrentValidation.basename(info.files().filePath(0));
            var save = inside(savePath);
            inside(save.resolve(filename));
            boolean hotSeed = upload && discovery && !info.isPrivate() && hotSetSize > 0;
            boolean silentSeed = upload && !hotSeed;
            var advertised = silentSeed || magnet == null ? null : parseMagnet(identity, magnet);
            try {
                boolean hasResume = !recheck && (resumeWriter.latest(identity) != null || Files.isRegularFile(resumePath(identity)));
                var resume = restore(identity, save, recheck);
                try {
                    var trackers = silentSeed ? Map.<String, Integer>of()
                            : (upload ? discoverTrackers(info, resume, advertised, false, false)
                                      : discoverTrackers(info, resume, advertised));
                    info.clearTrackers();
                    info.setWebSeeds(List.of());
                    // Loading only the original info preserves the identity and keeps
                    // unrelated outer settings from overwriting sanitized resume data.
                    resume.swig().set_ti(info.swig());
                    resume.savePath(save.toString());
                    var renamedFiles = new int_string_map();
                    resume.swig().set_renamed_files(renamedFiles);
                    renamedFiles.delete();
                    if (silentSeed) {
                        prepareSilentSeed(resume, recheck, hasResume);
                    } else {
                        prepare(resume, trackers);
                        var flags = resume.flags().and_(TorrentFlags.UPLOAD_MODE.or_(libtorrent.getDefault_dont_download()).inv());
                        resume.flags(upload ? flags.or_(TorrentFlags.UPLOAD_MODE) : flags);
                    }
                    resume.filePriorities(new Priority[]{Priority.FOUR});
                    var active = new ActiveTorrent(addNative(resume));
                    active.scope = scope;
                    active.name = expectedName != null ? expectedName : TorrentValidation.basename(info.files().filePath(0));
                    active.upload = upload;
                    active.resumeSeed = upload && !recheck;
                    if (hotSeed) {
                        registerHotSeed(identity);
                        active.lastSeedLookup = now();
                        checkSeedAt = 0;
                    }
                    torrents.put(identity, active);
                    if (upload && !info.isPrivate()) trackSeed(identity, scope);
                    var initialStatus = readCachedStatus(active.handle);
                    cachedStatuses.put(identity, initialStatus);
                    if (initialStatus.needSaveResume() && resumable(active)) needResumeIds.add(identity);
                    if (!upload) {
                        downloading.put(identity, true);
                        if (scope != null) rendezvousLookup.registerScope(scope);
                    }
                    if (recheck) active.handle.forceRecheck();
                } finally {
                    resume.swig().delete();
                }
            } finally {
                if (advertised != null) advertised.swig().delete();
            }
        }
    }

    public synchronized void verifySeed(Manifest entry) throws IOException {
        String id = entry.identity(), name = TorrentValidation.basename(entry.name());
        if (!id.matches("[0-9a-f]{40}")) throw new IllegalArgumentException("Invalid immutable snapshot identity");
        remove(id);
        Path directory = inside(root.resolve(".state/history").resolve(id));
        add(id, directory.resolve(name + ".btmeta"), directory, true, true, entry.magnet(), name, entry.size(), entry.scope());
        torrent(id).verifying = true;
    }

    public synchronized boolean seedVerified(String id) {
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

    public synchronized void finishSeedVerification(String id) {
        var active = torrents.get(id);
        if (active != null) active.verifying = false;
    }

    public synchronized void startDownload(Manifest entry) throws IOException {
        String id = entry.identity(), name = TorrentValidation.basename(entry.name());
        if (!id.matches("[0-9a-f]{40}")) throw new IllegalArgumentException("Invalid immutable snapshot identity");
        remove(id);
        Path save = inside(root.resolve(".state/staging").resolve(id));
        Path cached = inside(root.resolve(".state/history").resolve(id).resolve(name + ".btmeta"));
        if (Files.isRegularFile(cached)) add(id, cached, save, false, false, entry.magnet(), name, entry.size(), entry.scope());
        else if (entry.magnet() != null && !entry.magnet().isEmpty()) addMagnet(id, entry.magnet(), save, entry.scope());
        else throw new IllegalArgumentException("Package has no magnet link");
    }

    synchronized void addMagnet(String identity, String magnet, Path savePath) throws IOException {
        addMagnet(identity, magnet, savePath, null);
    }

    synchronized void addMagnet(String identity, String magnet, Path savePath, String scope) throws IOException {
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
                active.scope = scope;
                active.guarded = true;
                active.pending = true;
                active.audit.put("metadata_validated", false);
                active.audit.put("payload_before_validation", 0);
                torrents.put(identity, active);
                if (scope != null) rendezvousLookup.registerScope(scope);
                cachedStatuses.put(identity, readCachedStatus(active.handle));
                downloading.put(identity, false);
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

    private void prepareSilentSeed(AddTorrentParams params, boolean recheck, boolean hasResume) {
        var flags = params.flags()
                .or_(TorrentFlags.AUTO_MANAGED)
                .or_(TorrentFlags.PAUSED)
                .or_(TorrentFlags.UPLOAD_MODE)
                .or_(TorrentFlags.DISABLE_DHT)
                .or_(TorrentFlags.DISABLE_LSD);
        flags = discovery ? flags.and_(TorrentFlags.DISABLE_PEX.inv()) : flags.or_(TorrentFlags.DISABLE_PEX);
        flags = (!recheck && !hasResume) ? flags.or_(TorrentFlags.SEED_MODE) : flags.and_(TorrentFlags.SEED_MODE.inv());
        params.flags(flags.and_(libtorrent.getDefault_dont_download().inv()));
        params.urlSeeds(List.of());
        params.peers(List.of());
        params.dhtNodes(List.of());
        params.trackers(List.of());
        params.trackerTiers(List.of());
    }

    private void registerHotSeed(String identity) {
        hotSeeds.remove(identity);
        hotSeeds.add(identity);
        while (hotSeeds.size() > hotSetSize) {
            var it = hotSeeds.iterator();
            String oldest = it.next();
            it.remove();
            demoteToSilentSeed(oldest);
        }
    }

    private void demoteToSilentSeed(String identity) {
        var active = torrents.get(identity);
        if (active == null || !active.upload) return;
        active.lastSeedLookup = null;
        active.seedDemand = false;
        if (active.handle.isValid()) {
            var flags = TorrentFlags.AUTO_MANAGED
                    .or_(TorrentFlags.PAUSED)
                    .or_(TorrentFlags.UPLOAD_MODE)
                    .or_(TorrentFlags.DISABLE_DHT)
                    .or_(TorrentFlags.DISABLE_LSD);
            if (!discovery) flags = flags.or_(TorrentFlags.DISABLE_PEX);
            active.handle.setFlags(flags);
            active.handle.replaceTrackers(List.of());
        }
    }

    private void trackSeed(String identity, String scope) {
        if (!seedIndex.containsKey(identity)) {
            seedIndex.put(identity, seedIds.size());
            seedIds.add(identity);
        }
        if (scope != null && !scope.isBlank()) {
            String normalized = RendezvousKey.normalizeScope(scope);
            scopeSeedCounts.merge(normalized, 1, Integer::sum);
        }
    }

    private void untrackSeed(String identity, String scope) {
        Integer idx = seedIndex.remove(identity);
        if (idx != null) {
            int lastIdx = seedIds.size() - 1;
            String last = seedIds.remove(lastIdx);
            if (idx < lastIdx) {
                seedIds.set(idx, last);
                seedIndex.put(last, idx);
            }
        }
        if (scope != null && !scope.isBlank()) {
            String normalized = RendezvousKey.normalizeScope(scope);
            scopeSeedCounts.computeIfPresent(normalized, (k, count) -> count > 1 ? count - 1 : null);
        }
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

    public synchronized boolean acceptMetadata(Manifest manifest) throws IOException {
        var active = torrent(manifest.identity());
        var status = readStatus(active.handle);
        if (!status.hasMetadata()) {
            status.swig().delete();
            return false;
        }
        try (var info = active.handle.torrentFile()) {
            long downloaded = Math.max(status.totalPayloadDownload(), status.allTimeDownload());
            active.audit.put("payload_before_validation", downloaded);
            var decision = (Map<?, ?>) policy.btMetadataGuard(Map.of(
                    "downloaded", downloaded, "private", info.isPrivate(), "guarded", active.guarded));
            var bytes = info.bencode();
            int metadataBytes = TorrentSessionFiles.validate(info, bytes, manifest.identity(), manifest.name(), manifest.size());
            long knownSize = info.files().fileSize(0);
            active.name = TorrentValidation.basename(manifest.name());
            Path save = inside(Path.of(status.swig().getSave_path()));
            inside(save.resolve(manifest.name()));
            var target = inside(root.resolve(".state/history").resolve(manifest.identity())
                    .resolve(TorrentValidation.basename(manifest.name()) + ".btmeta"));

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
                if (active.scope == null && manifest.scope() != null) active.scope = manifest.scope();
                downloading.put(manifest.identity(), true);
                cachedStatuses.put(manifest.identity(), readCachedStatus(active.handle));
            } else {
                String scope = manifest.scope() != null ? manifest.scope() : active.scope;
                remove(manifest.identity());
                add(manifest.identity(), target, save, false, false, manifest.magnet(), scope);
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

    // Accessed under the same session lock as native handles. A new session starts without
    // any expired retry windows or staging jobs from the previous JVM.
    private final Set<String> receiving = new HashSet<>();
    private int seedLimit;
    private int appliedLimit = -1;

    public void receiving(Collection<String> active, int limit) {
        receiving.clear();
        receiving.addAll(active);
        uploadPolicy(limit);
    }

    Map<String,Object> uploadPolicy(Integer configured) {
        if (configured != null) seedLimit = configured;
        var policy = PeerPolicy.uploadLimit(Map.of("receiving",!receiving.isEmpty(),"seed_limit",seedLimit));
        int effective = ((Number)policy.get("effective_upload_limit")).intValue();
        if (configured != null && effective != appliedLimit) apply(Map.of("upload_rate_limit",effective),null);
        refreshRuntimeSummary();
        return policy;
    }

    void initialLimit(int limit) {
        seedLimit = limit;
        appliedLimit = limit;
        refreshRuntimeSummary();
    }

    private final Map<String,String> preparations = new HashMap<>();
    private final Map<String,Long> lastProgress = new HashMap<>();

    public String preparation(String id) { return preparations.get(id); }

    public void preparing(String id, String job) { preparations.put(id,job); }

    public void advanced(String id) {
        preparations.remove(id);
        lastProgress.put(id,System.nanoTime());
    }

    public double elapsed(String id, long now) {
        return (now - lastProgress.getOrDefault(id,now)) / 1e9;
    }

    public void clearAttempt(String id) {
        preparations.remove(id);
        lastProgress.remove(id);
        if (receiving.remove(id) && receiving.isEmpty()) uploadPolicy(seedLimit);
    }

    public enum ResumeMode { SAVE, DISCARD, JOURNAL }

    public synchronized void pause(String identity) {
        var active = torrents.get(identity);
        // A removed native handle can lose its identity before the alert is delivered.
        // Capture the checkpoint first, even on a rapid pause/resume between periodic saves.
        if (active != null && !active.upload && active.handle.isValid() && resumable(active)) {
            if (!resumeRequested.containsKey(identity)) requestResume(identity, active.handle, true);
            double end = now() + 0.5;
            while (resumeRequested.containsKey(identity) && now() < end) {
                nativeSession.wait_for_alert_ms(10);
                drainAlerts();
            }
        }
        remove(identity, ResumeMode.SAVE);
    }

    public synchronized void remove(String identity) { remove(identity, ResumeMode.SAVE); }

    public synchronized void remove(String identity, ResumeMode mode) {
        clearAttempt(identity);
        if (mode != ResumeMode.SAVE) {
            resumeRequested.remove(identity);
            resumeWaiting.remove(identity);
            if (mode == ResumeMode.JOURNAL) resumeWriter.freeze(identity);
            else resumeWriter.discard(identity);
        }
        var active = torrents.remove(identity);
        hotSeeds.remove(identity);
        cachedStatuses.remove(identity);
        needResumeIds.remove(identity);
        downloading.remove(identity);
        announceScheduler.removeWoken(identity);
        rendezvousLookup.forgetDownload(identity);
        if (active == null) return;
        if (active.upload) untrackSeed(identity, active.scope);
        if (active.handle.isValid()) {
            if (mode == ResumeMode.SAVE && resumable(active)) requestResume(identity, active.handle, false);
            nativeSession.remove_torrent(active.handle.swig());
        }
        active.handle.swig().delete();
        releaseGuard(active);
        releaseStaging(identity, active);
        checkSeedAt = 0;
    }

    public synchronized boolean flushed(String identity) {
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

    public synchronized void promote(String identity, Path from, Path to) throws IOException {
        var active = torrent(identity);
        Path source = inside(from);
        Path finalPath = inside(to);
        boolean publicSwarm;
        try (var info = active.handle.torrentFile()) {
            String filename = TorrentValidation.basename(info.files().filePath(0));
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
        rendezvousLookup.forgetDownload(identity);
        active.resumeSeed = true;
        active.flushReady = false;
        if (publicSwarm) trackSeed(identity, active.scope);
        if (discovery && publicSwarm && hotSetSize > 0) {
            registerHotSeed(identity);
            active.lastSeedLookup = now() - SEED_LOOKUP_INTERVAL;
            checkSeedAt = 0;
        } else {
            demoteToSilentSeed(identity);
        }
        active.downloadLookupAt = null;
        cachedStatuses.put(identity, readCachedStatus(active.handle));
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
        if (reachability.evaluate(now)) announceScheduler.resetDueTimers(now);
        if (discovery) refreshHotSeeds(now);
        List<Map<String, Object>> observations = new ArrayList<>();
        Map<String, Integer> peerCounts = new HashMap<>();
        observe(active -> !active.upload, (row, status) -> {
            var active = row.getValue();
            int numPeers = status.numPeers();
            peerCounts.put(row.getKey(), numPeers);
            var facts = new LinkedHashMap<String, Object>();
            facts.put("id", row.getKey());
            facts.put("seeding", status.isSeeding());
            facts.put("metadata_pending", active.pending);
            facts.put("has_metadata", status.hasMetadata());
            facts.put("peers", numPeers);
            facts.put("retry_at", active.downloadLookupAt);
            observations.add(facts);
        });
        if (observations.isEmpty()) {
            if (discovery) {
                rendezvousLookup.syncDemand(Map.of(), now, true, nativeSession.listen_port(),
                        reachability.externalIp(), dhtBudget, sessionHandle);
            }
            return;
        }
        var decision = (Map<?, ?>) policy.btDownloadLookup(Map.of(
                "now", now, "retry", LOOKUP_RETRY, "next", nextDownloadLookup, "discovery", discovery, "rows", observations));
        ((Map<?, ?>) decision.get("retries")).forEach((identity, stamp) ->
                torrent((String) identity).downloadLookupAt = ((Number) stamp).doubleValue());
        var endpoints = peers.stream().map(peer -> new TcpEndpoint(peer.host(), peer.port())).toList();
        var needyByScope = new LinkedHashMap<String, List<String>>();
        int listenPort = nativeSession.listen_port();
        String externalIp = reachability.externalIp();
        for (Object rawId : (List<?>) decision.get("connect")) {
            String identity = (String) rawId;
            var active = torrent(identity);
            var handle = active.handle;
            for (var endpoint : endpoints) handle.connectPeer(endpoint);
            if (discovery && active.scope != null) {
                var targets = new ArrayList<TcpEndpoint>(RendezvousLookup.FANOUT_LIMIT);
                boolean needsDemand = rendezvousLookup.handleActiveDownload(
                        identity, active.scope, peerCounts.getOrDefault(identity, 0),
                        now, dhtBudget, sessionHandle, true, listenPort, externalIp, targets);
                for (var ep : targets) handle.connectPeer(ep);
                if (needsDemand) {
                    needyByScope.computeIfAbsent(RendezvousKey.normalizeScope(active.scope), k -> new ArrayList<>()).add(identity);
                }
            }
        }
        if (discovery) {
            rendezvousLookup.syncDemand(needyByScope, now, true, listenPort, externalIp, dhtBudget, sessionHandle);
        }
        if (decision.get("announce") instanceof String identity && dhtBudget.tryAcquire(now)) {
            var active = torrent(identity);
            active.handle.forceDHTAnnounce();
            active.downloadLookupAt = now + LOOKUP_RETRY;
            nextDownloadLookup = now + 2;
        }
    }

    private void refreshHotSeeds(double now) {
        if (hotSeeds.isEmpty() || now < Math.max(nextSeedLookup, checkSeedAt)) return;
        List<Map<String, Object>> observations = new ArrayList<>();
        for (String identity : hotSeeds) {
            var active = torrents.get(identity);
            if (active != null && active.lastSeedLookup != null) {
                observations.add(Map.of("id", identity, "last", active.lastSeedLookup, "demand", active.seedDemand));
            }
        }
        if (observations.isEmpty()) return;
        var decision = (Map<?, ?>) policy.btSeedLookup(Map.of(
                "rows", observations, "now", now, "idle", SEED_LOOKUP_INTERVAL, "retry", LOOKUP_RETRY));
        if (!(decision.get("selected") instanceof String identity)) {
            checkSeedAt = decision.get("check_at") instanceof Number stamp ? stamp.doubleValue() : 0;
            return;
        }
        if (!dhtBudget.tryAcquire(now)) return;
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
        double currentTime = now();
        if (reachability.evaluate(currentTime)) announceScheduler.resetDueTimers(currentTime);
        if (discovery) {
            double statsInterval = statsReceivedCount == 0 ? 0.5 : 5.0;
            if (currentTime - lastStatsPostedAt >= statsInterval) {
                nativeSession.post_session_stats();
                lastStatsPostedAt = currentTime;
            }
            announceScheduler.syncScopes(scopeSeedCounts.keySet(), currentTime);
            boolean needMutable = announceScheduler.tick(currentTime, discovery, reachability,
                    sessionStats.metric("dht.dht_nodes"), nativeSession.listen_port(), legacyRotation,
                    seedIds, hotSeeds, dhtBudget, sessionHandle, this::announceLegacySeed);
            setMutableAlerts(needMutable);
        } else {
            setMutableAlerts(false);
        }
        requeueIdleWokenSeeds(currentTime);
        boolean activeWork = guardCount > 0 || !downloading.isEmpty() || torrents.values().stream().anyMatch(a -> a.verifying);
        if (activeWork || currentTime - lastUpdatesPostedAt >= 1.0) {
            nativeSession.post_torrent_updates(TorrentHandle.QUERY_SAVE_PATH);
            lastUpdatesPostedAt = currentTime;
        }
        if (activeWork) {
            nativeSession.wait_for_alert_ms(5);
            drainAlerts();
        }
        refreshRuntimeSummary();
        if (currentTime - resumeSavedAt > 30) {
            saveResume(true);
            resumeSavedAt = currentTime;
            downloadSavedAt = currentTime;
        } else if (currentTime - downloadSavedAt > 5 && !downloading.isEmpty()) {
            // Preserve short recovery checkpoints for incomplete files without rewriting idle seeds.
            downloading.forEach((id, accepted) -> {
                if (accepted && !resumeRequested.containsKey(id)) resumeWaiting.add(id);
            });
            dispatchResumes();
            downloadSavedAt = currentTime;
        }
    }

    private void announceLegacySeed(String identity) {
        var active = torrents.get(identity);
        if (active == null || !active.upload || !active.handle.isValid()) return;
        if (cachedStatus(identity, active.handle).isSeeding()) active.handle.forceDHTAnnounce();
    }

    private void requeueIdleWokenSeeds(double currentTime) {
        for (var entry : announceScheduler.wokenSeedsSnapshot().entrySet()) {
            if (currentTime < entry.getValue()) continue;
            String id = entry.getKey();
            var active = torrents.get(id);
            if (active == null || !active.upload || !active.handle.isValid()) {
                announceScheduler.removeWoken(id);
                continue;
            }
            var status = cachedStatus(id, active.handle);
            if (status.numPeers() > 0) {
                announceScheduler.markWoken(id, currentTime);
            } else {
                announceScheduler.removeWoken(id);
                if (!hotSeeds.contains(id)) demoteToSilentSeed(id);
            }
        }
    }

    private void wakeSeedAndConnect(String identity, List<TcpEndpoint> endpoints, double now) {
        var active = torrents.get(identity);
        if (active == null || !active.upload || !active.handle.isValid()) return;
        active.handle.unsetFlags(TorrentFlags.PAUSED.or_(TorrentFlags.AUTO_MANAGED));
        announceScheduler.markWoken(identity, now);
        for (var endpoint : endpoints) active.handle.connectPeer(endpoint);
    }

    private void setMutableAlerts(boolean enabled) {
        if (mutableAlertsEnabled == enabled) return;
        var pack = new settings_pack();
        try {
            pack.set_int(settings_pack.int_types.alert_mask.swigValue(), TorrentSessionSettings.alertMask(enabled));
            nativeSession.apply_settings(pack);
            mutableAlertsEnabled = enabled;
        } finally {
            pack.delete();
        }
    }

    private void drainAlerts() {
        nativeSession.pop_alerts(nativeAlerts);
        double eventTime = now();
        int selfPort = nativeSession.listen_port();
        String selfExtIp = reachability.externalIp();
        for (var base : nativeAlerts) {
            var alert = Alerts.cast(base);
            if (overlay != null && alert instanceof ListenSucceededAlert listen)
                lastListenEvent = listen.socketType() + " " + listen.address() + ":" + listen.port();
            if (alert instanceof ListenSucceededAlert listen && listen.socketType() == SocketType.TCP) {
                var ip = listen.address().toString();
                if (ip.equals("127.0.0.1") || ip.equals("0.0.0.0")) loopbackPort = listen.port();
                if (ip.equals(overlay) && listen.port() > 0) overlayPort = listen.port();
            } else if (alert instanceof ListenFailedAlert listen) {
                if (overlay != null) {
                    lastListenEvent = "FAILED " + listen.socketType() + " " + listen.address() + ":"
                            + listen.port() + " (" + listen.message() + ")";
                    if (overlayPort == null) overlayBindFailed = true;
                }
                if (listen.socketType() == SocketType.TCP && Objects.equals(loopbackPort, listen.port())) {
                    loopbackPort = null;
                }
            } else if (alert instanceof PortmapAlert portmap) {
                if (reachability.onPortmap(portmap.externalPort())) announceScheduler.resetDueTimers(eventTime);
            } else if (alert instanceof PortmapErrorAlert) {
                if (reachability.onPortmapError(eventTime)) announceScheduler.resetDueTimers(eventTime);
            } else if (alert instanceof ExternalIpAlert ext) {
                reachability.onExternalIp(ext.externalAddress());
            } else if (alert instanceof IncomingConnectionAlert) {
                if (reachability.onIncomingConnection()) announceScheduler.resetDueTimers(eventTime);
            } else if (alert instanceof DhtGetPeersReplyAlert reply) {
                rendezvousLookup.recordSupplyReply(reply.infoHash(), reply.peers(), eventTime, selfPort, selfExtIp);
                announceScheduler.onDemandPeersReply(reply.infoHash(), reply.peers(), eventTime, selfPort, selfExtIp);
            } else if (alert instanceof DhtMutableItemAlert mutable) {
                var commands = announceScheduler.onMutableItem(mutable.key(), mutable.item(), eventTime, id -> {
                    var active = torrents.get(id);
                    return active != null && active.upload && active.handle.isValid();
                });
                for (var command : commands) wakeSeedAndConnect(command.identity(), command.endpoints(), eventTime);
            } else if (alert instanceof StateUpdateAlert update) {
                for (var status : update.status()) {
                    if (!status.swig().getInfo_hashes().has_v1()) continue;
                    String id = status.infoHashV1().toHex();
                    var active = torrents.get(id);
                    if (active == null) continue;
                    var fresh = CachedStatus.from(status);
                    cachedStatuses.put(id, fresh);
                    if (fresh.needSaveResume() && resumable(active)) needResumeIds.add(id);
                    else needResumeIds.remove(id);
                }
            } else if (alert instanceof SessionStatsAlert st) {
                sessionStats.record(st);
                statsReceivedCount++;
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

    private void saveResumeAlert(SaveResumeDataAlert alert) {
        var params = alert.params();
        String identity = params.getInfoHashes().getV1().toHex();
        // A discard cancels the outstanding request. Reject late replies without retaining IDs forever.
        if (!resumeRequested.remove(identity, alert.handle().id())) return;
        var active = torrents.get(identity);
        if (active != null && active.handle.id() != alert.handle().id()) return;
        if (active != null && active.resumeSeed && !params.savePath().equals(active.handle.savePath())) return;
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
                    // A completed move invalidates every outstanding staging-path snapshot.
                    // Retire it before the staging link disappears, then request the seed path.
                    resumeWriter.discard(identity);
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
        if (modified) {
            var it = needResumeIds.iterator();
            while (it.hasNext()) {
                String id = it.next();
                var active = torrents.get(id);
                if (active == null || !resumable(active) || !active.handle.isValid()) {
                    it.remove();
                    continue;
                }
                if (!resumeRequested.containsKey(id)) resumeWaiting.add(id);
            }
        } else {
            observe(TorrentSession::resumable, (row,status) -> {
                if (status.needSaveResume() && !resumeRequested.containsKey(row.getKey())) resumeWaiting.add(row.getKey());
            });
        }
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
        int limit = TorrentPolicy.restoreLimit(automatic, wanted.size());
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
                String name = TorrentValidation.basename(seed.name());
                Path directory = inside(root.resolve(".state/history").resolve(id));
                add(id, directory.resolve(name + ".btmeta"), directory, false, true, seed.magnet(), name, seed.size(), seed.scope());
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
            if (!wanted.containsKey(id)) {
                removed.add(id);
                return;
            }
            if (active.move == null && !active.handle.isValid()) {
                rejected.put(id, "本地文件未通过 BT 分片检查。");
                removed.add(id);
                return;
            }
            if (active.move == null) {
                var status = cachedStatus(id, active.handle);
                if (status.isSeeding()) return;
                switch (status.state().name()) {
                    case "CHECKING_FILES", "CHECKING_RESUME_DATA", "QUEUED_FOR_CHECKING" -> {}
                    default -> {
                        rejected.put(id, "本地文件未通过 BT 分片检查。");
                        removed.add(id);
                    }
                }
            }
        });
    }

    public boolean rootedAt(Path expected) {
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
        if (includeDownloads) {
            torrents.forEach((id, active) -> {
                if (!active.upload && active.handle.isValid()) downloads.put(id, cachedStatus(id, active.handle).statusView());
            });
        }
        result.put("downloads", downloads);
        result.put("errors", errors);
        result.put("moved", List.copyOf(movedSincePoll));
        movedSincePoll.clear();
        return result;
    }

    synchronized Integer seedingPort() {
        if (loopbackPort == null || !nativeSession.is_listening()) return null;
        for (var row : torrents.entrySet()) {
            var active = row.getValue();
            if (!active.upload || !active.handle.isValid()) continue;
            if (cachedStatus(row.getKey(), active.handle).isSeeding()) return loopbackPort;
        }
        return null;
    }

    private CachedStatus cachedStatus(String identity, TorrentHandle handle) {
        var cached = cachedStatuses.get(identity);
        if (cached != null) return cached;
        var fresh = readCachedStatus(handle);
        cachedStatuses.put(identity, fresh);
        return fresh;
    }

    private static CachedStatus readCachedStatus(TorrentHandle handle) {
        var status = readStatus(handle);
        try {
            return CachedStatus.from(status);
        } finally {
            status.swig().delete();
        }
    }

    synchronized Map<String, Object> stats() {
        long target = statsReceivedCount + 1;
        nativeSession.post_session_stats();
        lastStatsPostedAt = now();
        double end = lastStatsPostedAt + 0.2;
        while (statsReceivedCount < target && now() < end) {
            nativeSession.wait_for_alert_ms(20);
            drainAlerts();
        }
        double timestamp = now();
        return sessionStats.snapshot(torrents.size(), hotSeeds.size(), dhtBudget.availableTokens(timestamp), Map.of(
                "network_profile", networkProfile.id(),
                "reachability", reachability.mode().name().toLowerCase(Locale.ROOT),
                "external_port", reachability.externalPort(),
                "incoming_connections", reachability.incomingConnections(),
                "scopes_seeded", scopeSeedCounts.size(),
                "hot_set_size", hotSetSize,
                "rendezvous_candidates", rendezvousLookup.cachedCandidateCount()));
    }

    RuntimeSummary runtimeSummarySnapshot() {
        return runtimeSummary;
    }

    private void refreshRuntimeSummary() {
        if (closed) return;
        long down = 0, up = 0;
        int peers = 0;
        for (var status : cachedStatuses.values()) {
            down += Math.max(0, status.downloadRate());
            up += Math.max(0, status.uploadRate());
            peers += Math.max(0, status.numPeers());
        }
        var policy = PeerPolicy.uploadLimit(Map.of("receiving", !receiving.isEmpty(), "seed_limit", seedLimit));
        runtimeSummary = new RuntimeSummary(
                down, up, peers,
                nativeSession.is_listening(), nativeSession.listen_port(),
                (String) policy.get("upload_limit_mode"),
                ((Number) policy.get("effective_upload_limit")).intValue());
    }

    /** On-demand DHT/Rendezvous supply lookup; does not start any download. */
    synchronized Map<String, Object> scanSupplyPeers(List<String> requestedScopes) {
        var result = new LinkedHashMap<String, Object>();
        result.put("discovery", discovery);
        result.put("dht_nodes", sessionStats.metric("dht.dht_nodes"));
        if (!discovery) {
            result.put("candidates", List.of());
            result.put("machine_count", 0);
            result.put("scopes_scanned", 0);
            result.put("note", overlay != null ? "组网隔离模式未启用公网 DHT 发现。" : "未开启 DHT 节点发现，无法扫描候选节点。");
            return result;
        }
        var targetScopes = new LinkedHashSet<String>();
        if (requestedScopes != null) {
            for (String s : requestedScopes) {
                if (s != null && !s.isBlank() && targetScopes.size() < 16) targetScopes.add(s.trim());
            }
        }
        if (targetScopes.isEmpty()) {
            for (String s : scopeSeedCounts.keySet()) {
                if (targetScopes.size() >= 16) break;
                targetScopes.add(s);
            }
        }
        if (targetScopes.isEmpty()) {
            for (String s : rendezvousLookup.registeredScopes()) {
                if (targetScopes.size() >= 16) break;
                targetScopes.add(s);
            }
        }
        double started = now();
        for (String scope : targetScopes) {
            rendezvousLookup.triggerSupplyLookup(scope, sessionHandle, started);
        }
        nativeSession.post_session_stats();
        lastStatsPostedAt = started;
        if (!targetScopes.isEmpty()) {
            double deadline = started + 2.5;
            while (now() < deadline) {
                nativeSession.wait_for_alert_ms(100);
                drainAlerts();
            }
        }
        long dhtNodes = sessionStats.metric("dht.dht_nodes");
        var candidates = rendezvousLookup.snapshotCandidates(
                List.copyOf(targetScopes), now(), nativeSession.listen_port(), reachability.externalIp());
        var machines = new LinkedHashSet<String>();
        for (var row : candidates) machines.add(String.valueOf(row.get("ip")));
        result.put("candidates", candidates);
        result.put("machine_count", machines.size());
        result.put("scopes_scanned", targetScopes.size());
        result.put("dht_nodes", dhtNodes);
        if (targetScopes.isEmpty()) {
            result.put("note", "暂无可扫描的数据集范围。");
        } else if (dhtNodes == 0) {
            result.put("note", "DHT 正在启动引导中（当前 DHT 节点数为 0），可稍后再扫一次。");
        } else if (candidates.isEmpty()) {
            result.put("note", "本次 DHT 扫描未发现新的在线候选节点。");
        } else {
            result.put("note", "");
        }
        return result;
    }

    /** On-demand inspection of connected upload and download peers; only touches torrents with active peers. */
    synchronized Map<String, Object> uploadPeers() {
        var uploadRows = new ArrayList<Map<String, Object>>();
        var downloadRows = new ArrayList<Map<String, Object>>();
        var uploadMachines = new LinkedHashSet<String>();
        var downloadMachines = new LinkedHashSet<String>();
        long totalUploadRate = 0;
        long totalDownloadRate = 0;
        var peers = new peer_info_vector();
        try {
            for (var entry : torrents.entrySet()) {
                String id = entry.getKey();
                var active = entry.getValue();
                var cached = cachedStatuses.get(id);
                if (cached == null || cached.numPeers() <= 0 || !active.handle.isValid()) continue;
                peers.clear();
                active.handle.swig().get_peer_info(peers);
                for (var peer : peers) {
                    if ((peer.getFlags().to_int() & PEER_HANDSHAKE) != 0) continue;
                    int upRate = Math.max(0, peer.getPayload_up_speed());
                    int downRate = Math.max(0, peer.getPayload_down_speed());
                    long uploaded = Math.max(0L, peer.getTotal_upload());
                    long downloaded = Math.max(0L, peer.getTotal_download());
                    var remote = new TcpEndpoint(peer.remote_endpoint());
                    String ip = remote.address().toString();
                    if (ip.startsWith("::ffff:") && ip.lastIndexOf('.') >= 0) ip = ip.substring(7);
                    String endpoint = ip + ":" + remote.port();
                    String scope = active.scope != null ? active.scope : "";
                    String name = active.name != null ? active.name : "";
                    float progress = peer.getProgress();

                    if (active.upload || upRate > 0 || uploaded > 0) {
                        uploadMachines.add(ip);
                        totalUploadRate += upRate;
                        var item = new LinkedHashMap<String, Object>();
                        item.put("ip", ip);
                        item.put("port", remote.port());
                        item.put("endpoint", endpoint);
                        item.put("upload_rate", upRate);
                        item.put("download_rate", downRate);
                        item.put("uploaded", uploaded);
                        item.put("downloaded", downloaded);
                        item.put("progress", progress);
                        item.put("identity", id);
                        item.put("scope", scope);
                        item.put("name", name);
                        uploadRows.add(item);
                    }
                    if (!active.upload || downRate > 0 || downloaded > 0) {
                        downloadMachines.add(ip);
                        totalDownloadRate += downRate;
                        var item = new LinkedHashMap<String, Object>();
                        item.put("ip", ip);
                        item.put("port", remote.port());
                        item.put("endpoint", endpoint);
                        item.put("upload_rate", upRate);
                        item.put("download_rate", downRate);
                        item.put("uploaded", uploaded);
                        item.put("downloaded", downloaded);
                        item.put("progress", progress);
                        item.put("identity", id);
                        item.put("scope", scope);
                        item.put("name", name);
                        downloadRows.add(item);
                    }
                }
            }
        } finally {
            peers.delete();
        }
        uploadRows.sort(Comparator.<Map<String, Object>>comparingLong(r -> ((Number) r.get("upload_rate")).longValue()).reversed()
                .thenComparing(Comparator.<Map<String, Object>>comparingLong(r -> ((Number) r.get("uploaded")).longValue()).reversed())
                .thenComparing(r -> String.valueOf(r.get("endpoint"))));
        downloadRows.sort(Comparator.<Map<String, Object>>comparingLong(r -> ((Number) r.get("download_rate")).longValue()).reversed()
                .thenComparing(Comparator.<Map<String, Object>>comparingLong(r -> ((Number) r.get("downloaded")).longValue()).reversed())
                .thenComparing(r -> String.valueOf(r.get("endpoint"))));
        var result = new LinkedHashMap<String, Object>();
        result.put("peers", uploadRows);
        result.put("machine_count", uploadMachines.size());
        result.put("connection_count", uploadRows.size());
        result.put("total_upload_rate", totalUploadRate);
        result.put("download_peers", downloadRows);
        result.put("download_machine_count", downloadMachines.size());
        result.put("download_connection_count", downloadRows.size());
        result.put("total_download_rate", totalDownloadRate);
        return result;
    }

    synchronized List<Map<String, Object>> transferStatus() {
        var result = new ArrayList<Map<String, Object>>(torrents.size());
        torrents.forEach((id, active) -> {
            if (active.handle.isValid()) result.add(cachedStatus(id, active.handle).transferView(id));
        });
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
        if (withTransfers || !wanted.isEmpty()) torrents.forEach((id, active) -> {
            if (!active.handle.isValid()) return;
            var state = cachedStatus(id, active.handle);
            if (withTransfers) transfers.add(state.transferView(id));
            activity.observe(id, active.move != null, state.isSeeding(), state.uploadRate(), state.numPeers());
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

    public synchronized Map<String, Object> statuses(List<?> requested) {
        var result = new LinkedHashMap<String, Object>();
        for (Object key : requested == null ? torrents.keySet() : requested) {
            var active = torrents.get(key);
            if (active == null || !active.handle.isValid()) continue;
            var id = (String) key;
            result.put(id, cachedStatus(id, active.handle).statusView());
        }
        return result;
    }

    public synchronized Map<String, Map<String, Object>> downloadStatuses(Set<?> verifying) {
        var result = new LinkedHashMap<String, Map<String, Object>>();
        observe(active -> !active.upload, (row, status) -> {
            if (!verifying.contains(row.getKey())) result.put(row.getKey(), statusView(status));
        });
        return result;
    }

    public Set<String> metadataLookups() {
        var ids = new HashSet<String>();
        downloading.forEach((id, accepted) -> { if (!accepted) ids.add(id); });
        return ids;
    }

    public boolean pending(String id) { return torrent(id).pending; }
    public boolean valid(String id) {
        var active = torrents.get(id);
        return active != null && active.handle.isValid();
    }

    public synchronized Map<String, Object> metadataAudit(String identity) { return Map.copyOf(torrent(identity).audit); }

    public synchronized Path completedFile(Manifest manifest) throws IOException {
        var active = torrent(manifest.identity());
        var save = inside(Path.of(active.handle.savePath()));
        if (!save.equals(root.resolve(".state/staging").resolve(manifest.identity())))
            throw new IllegalArgumentException("Completed torrent is outside its download staging directory");
        return inside(save.resolve(manifest.name()));
    }

    public synchronized long validateCompleted(Manifest manifest) {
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
        return CachedStatus.from(status).statusView();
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
        int currentConnections = 50;
        if (values.containsKey("network_profile")) {
            var current = nativeSession.get_settings();
            try { currentConnections = current.get_int(settings_pack.int_types.connections_limit.swigValue()); }
            finally { current.delete(); }
        }
        var settings = TorrentSessionSettings.updates(values, overlay != null, currentConnections);
        try {
            if (values.containsKey("listen_interfaces")) loopbackPort = null;
            nativeSession.apply_settings(settings.swig());
            if (values.get("upload_rate_limit") instanceof Number cap) appliedLimit = cap.intValue();
            if (values.get("network_profile") instanceof String rawProfile && overlay == null) {
                var parsed = NetworkProfile.parse(rawProfile);
                if (parsed != networkProfile) {
                    networkProfile = parsed;
                    dhtBudget = new DhtBudget(networkProfile.dhtBudgetRate(), networkProfile.dhtBudgetCapacity());
                    announceScheduler.resetDueTimers(now());
                }
            }
            if (discovery != null) this.discovery = overlay == null && discovery;
            if (values.containsKey("enable_incoming_tcp") || values.containsKey("enable_incoming_utp")) {
                var effective = nativeSession.get_settings();
                try {
                    boolean inEnabled = effective.get_bool(settings_pack.bool_types.enable_incoming_tcp.swigValue())
                            || effective.get_bool(settings_pack.bool_types.enable_incoming_utp.swigValue());
                    if (reachability.onInboundSettingsChanged(inEnabled, now())) {
                        announceScheduler.resetDueTimers(now());
                    }
                } finally {
                    effective.delete();
                }
            }
            if (overlay == null && (Boolean.TRUE.equals(values.get("enable_dht")) || Boolean.TRUE.equals(discovery))) {
                double due = now() - SEED_LOOKUP_INTERVAL;
                hotSeeds.forEach(id -> {
                    var active = torrents.get(id);
                    if (active != null && active.lastSeedLookup != null) active.lastSeedLookup = due;
                });
                checkSeedAt = 0;
                announceScheduler.resetDueTimers(now());
            }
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
        observe(active -> active.handle.isValid(), (row, status) -> {
            var fresh = CachedStatus.from(status);
            cachedStatuses.put(row.getKey(), fresh);
            if (fresh.numPeers() > 0) connected.put(row.getKey(), row.getValue().handle);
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
