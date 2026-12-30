package org.freequantdb.runtime;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.modules.catalog.service.CatalogSources;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;
import org.freequantdb.modules.settings.service.RootDirectories;
import org.freequantdb.modules.seeding.service.SeedInventory;
import org.freequantdb.modules.settings.service.RootSettings;
import org.freequantdb.modules.storage.service.SnapshotFiles;
import org.freequantdb.infrastructure.torrent.TorrentSessions;
import org.freequantdb.modules.transfer.service.TransferWorker;

import org.freequantdb.infrastructure.sqlite.RootFileLock;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;

import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.Proxy;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

/** Open the same pinned root and invoke the same Spring domains as a desktop client. */
@Service
@SuppressWarnings("unchecked")
public final class LocalRuntime {
    private final AsyncOperations asyncOperations;
    private final CatalogSources catalogSources;
    private final DatasetRegistryApi registryStorage;
    private final RootDirectories rootDirectories;
    private final RootSettings rootSettings;
    private final SeedInventory seedInventory;
    private final SnapshotFiles snapshotFiles;
    private final TorrentSessions torrentSessions;
    private final TransferWorker transferWorker;
    private final WorkerProcesses workerProcesses;

    private final ObjectMapper json;

    public LocalRuntime(ObjectMapper json,
            AsyncOperations asyncOperations,
            CatalogSources catalogSources,
            DatasetRegistryApi registryStorage,
            RootDirectories rootDirectories,
            RootSettings rootSettings,
            SeedInventory seedInventory,
            SnapshotFiles snapshotFiles,
            TorrentSessions torrentSessions,
            TransferWorker transferWorker,
            WorkerProcesses workerProcesses) {
        this.asyncOperations = asyncOperations;
        this.catalogSources = catalogSources;
        this.registryStorage = registryStorage;
        this.rootDirectories = rootDirectories;
        this.rootSettings = rootSettings;
        this.seedInventory = seedInventory;
        this.snapshotFiles = snapshotFiles;
        this.torrentSessions = torrentSessions;
        this.transferWorker = transferWorker;
        this.workerProcesses = workerProcesses;
        this.json = json;
    }

    private static String expand(String value, String home) {
        if (value == null) return null;
        if (value.equals("~")) return home;
        if (value.startsWith("~/") || value.startsWith("~\\")) return Path.of(home).resolve(value.substring(2)).toString();
        return value;
    }

    static String defaultDirectory() {
        return Path.of(home(), ".fqdb").toString();
    }

    private static String home() {
        return System.getenv().getOrDefault(System.getProperty("os.name").startsWith("Windows")
                ? "USERPROFILE" : "HOME", System.getProperty("user.home"));
    }

    public Root open(String explicit, Map<String,Object> selection) throws IOException {
        var env = System.getenv();
        boolean windows = System.getProperty("os.name").startsWith("Windows");
        String home = home();
        Path registry = windows
                ? Path.of(env.getOrDefault("LOCALAPPDATA", home + "/AppData/Local"), "FQDB", "config.json")
                : Path.of(env.getOrDefault("XDG_CONFIG_HOME", home + "/.config"), "fqdb", "config.json");
        var options = new HashMap<String,Object>();
        options.put("registry", expand(env.getOrDefault("FQDB_USER_CONFIG", registry.toString()), home));
        options.put("cwd", Path.of("").toAbsolutePath().toString());
        options.put("default", defaultDirectory());
        options.put("environment", expand(env.get("FQDB_DATA_DIR"), home));
        if (selection != null) options.putAll(selection);
        options.put("explicit", expand(explicit, home));
        Map<String,Object> opened = ((Map<String,Object>) rootDirectories.rootOpen(options));
        var state = asyncOperations.await(rootDirectories.rootEnsure(Map.of("state", opened)));
        var guard = new WorkerRoot(Path.of((String) state.get("root")));
        var db = LocalFileEvidence.checked(guard.checked(), ".state/state/index.sqlite3");
        org.freequantdb.infrastructure.sqlite.SqliteAccess.initialize(db.toString());
        registryStorage.installDefaults(db.toString());
        if (Files.exists(LocalFileEvidence.checked(guard.checked(), ".state/commits")))
            asyncOperations.await(snapshotFiles.snapshotRecover(Map.of("root", guard.checked().toString())));
        return new Root(guard, db.toString(), state, (String)options.get("registry"), (String)options.getOrDefault("default_source",
                org.freequantdb.modules.catalog.model.CatalogLocation.defaultSource()));
    }

    public final class Root {
        private final WorkerRoot guard;
        private final String db;
        private final String registry;
        private final Map<String,Object> state;

        private final String defaultSource;

        Root(WorkerRoot guard, String db, Map<String,Object> state, String registry, String defaultSource) {
            this.registry = registry;
            this.defaultSource = defaultSource;
            this.guard = guard;
            this.db = db;
            this.state = state;
        }

        void select() {
            asyncOperations.await(rootDirectories.rootRemember(Map.of("state",state,"registry",registry,"select",true)));
        }

        private static final long READ_CHECK_TTL = 2_000_000_000L;

        String database() { guard.checked(); return db; }
        WorkerRoot workerRoot() { return guard; }

        public String path() { return guard.checked().toString(); }

        public String cachedPath() { return guard.checkedRecently(READ_CHECK_TTL).toString(); }

        public String defaultSource() { return defaultSource; }

        public String primary() {
            return org.freequantdb.modules.catalog.model.CatalogLocation.root(defaultSource);
        }

        public Object refresh(Object source) {
            var args = new HashMap<String,Object>();
            args.put("root",path());
            args.put("default_source",defaultSource);
            args.put("source",source);
            return asyncOperations.await(catalogSources.catalogRefresh(args)).get("value");
        }

        public Map<String,Object> settings() {
            Map<String,Object> data = ((Map<String,Object>) rootDirectories.rootRead(Map.of("state", state)));
            return (Map<String,Object>) data.get("settings");
        }

        public Map<String,Object> readSettings() {
            Path rootPath = guard.checkedRecently(READ_CHECK_TTL);
            Path file = rootPath.resolve(".state").resolve("config.json");
            try { return rootSettings.readAtRecently(file, READ_CHECK_TTL); }
            catch (IOException error) { throw new IllegalArgumentException("Invalid data root configuration: " + file, error); }
        }

        public Map<String,Object> databaseArgs(Map<String,Object> fields) {
            guard.checked();
            var args = new HashMap<>(fields);
            args.put("path", db);
            return args;
        }

        public Map<String,Object> readDatabaseArgs(Map<String,Object> fields) {
            guard.checkedRecently(READ_CHECK_TTL);
            var args = new HashMap<>(fields);
            args.put("path", db);
            return args;
        }

        public Map<String,Object> updateSettings(Map<String,Object> updates) {
            var result = asyncOperations.await(rootDirectories.rootWrite(Map.of("state",state,"updates",updates)));
            return (Map<String,Object>) result.get("settings");
        }

        Map<String,Object> changePeer(String kind, String action, Map<String,Object> item) {
            var fields = new HashMap<>(item);
            boolean reconnect = Boolean.TRUE.equals(fields.remove("reconnect"));
            return asyncOperations.await(rootDirectories.rootPeers(Map.of("state",state,"kind",kind,"action",action,"item",fields,
                    "reconnect",reconnect)));
        }

        public String openSession(Map<String,Object> settings) {
            var input = new HashMap<String,Object>();
            input.put("root",path());
            for (String key : List.of("overlay","listen","discovery","upload_limit","download_limit","connections_limit",
                    "priority_rules","network_profile","hot_set_size","legacy_rotation"))
                if (settings.containsKey(key)) input.put(key,settings.get(key));
            return ((String) torrentSessions.btSessionOpen(input));
        }

        public Map<String,Object> scanSeeds(Map<String,Object> settings) {
            var options = new HashMap<String,Object>();
            options.put("root",path());
            options.put("path",db);
            options.put("native_issues",Map.of());
            options.put("uploading",List.of());
            options.put("keep_old",settings.get("seed_old_versions"));
            options.put("scopes",settings.get("provider_scopes"));
            options.put("start",settings.get("provider_start"));
            options.put("end",settings.get("provider_end"));
            options.put("execution_config", org.freequantdb.infrastructure.execution.ExecutionConfig.fromSettings(settings));
            return asyncOperations.await(seedInventory.scanInventory(options));
        }

        public void advance(String session, List<String> ids, Map<String,Object> settings, boolean seed) {
            asyncOperations.await(transferWorker.advanceSession(Map.of("session",session,"authorized",ids,"root",path(),
                    "path",db,"enabled",seed,"settings",settings,"verifying",List.of(),
                    "peer_timeout",settings.get("peer_timeout"),"max_retries",settings.get("max_retries"),
                    "retry_interval",settings.get("retry_interval"))));
        }

        public RootFileLock lock() throws IOException {
            return RootFileLock.acquire(LocalFileEvidence.checked(guard.checked(), ".state/state/service.lock"),0);
        }

        public Map<String,Object> endpoint() {
            return ((Map<String,Object>) workerProcesses.workerEndpoint(Map.of("root", path())));
        }

        /** Only trusted fixed routes may use a health-checked, same-root loopback endpoint. */
        public <T> T exchange(Map<String,Object> endpoint, String route, Map<String,Object> body) throws IOException {
            guard.checked();
            if (endpoint == null) throw new IllegalStateException("Start the local transfer service before downloading");
            var url = URI.create((String) endpoint.get("url")).resolve(route).toURL();
            var http = (HttpURLConnection) url.openConnection(Proxy.NO_PROXY);
            try {
                http.setConnectTimeout(3000);
                http.setReadTimeout(body == null ? 30000 : 300000);
                http.setInstanceFollowRedirects(false);
                http.setRequestProperty("Authorization", "Bearer " + endpoint.get("token"));
                if (body != null) {
                    var bytes = json.writeValueAsBytes(body);
                    http.setRequestMethod("POST");
                    http.setRequestProperty("Content-Type", "application/json");
                    http.setDoOutput(true);
                    http.setFixedLengthStreamingMode(bytes.length);
                    try (var output = http.getOutputStream()) { output.write(bytes); }
                }
                if (http.getResponseCode() / 100 != 2)
                    throw new IOException("Local service returned HTTP " + http.getResponseCode());
                try (var input = http.getInputStream()) { return (T) json.readValue(input, Object.class); }
            } finally { http.disconnect(); }
        }
    }
}
