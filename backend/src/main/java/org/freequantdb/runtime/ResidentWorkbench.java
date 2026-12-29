package org.freequantdb.runtime;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.execution.ExecutionConfig;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.infrastructure.filesystem.DesktopFolders;
import org.freequantdb.infrastructure.sqlite.MountedStorage;
import org.freequantdb.modules.publication.model.AuthoredPackage;
import org.freequantdb.modules.catalog.service.CatalogEdits;
import org.freequantdb.modules.planning.service.CatalogInspection;
import org.freequantdb.modules.catalog.service.CatalogMirrorSync;
import org.freequantdb.modules.validation.service.CatalogPackageHash;
import org.freequantdb.modules.catalog.service.CatalogSources;
import org.freequantdb.modules.download.service.DownloadManagement;
import org.freequantdb.modules.jobs.JobScheduler;
import org.freequantdb.modules.maintenance.service.LocalPackageRemoval;
import org.freequantdb.modules.market.service.MarketDefinitions;
import org.freequantdb.modules.planning.service.OverviewSnapshot;
import org.freequantdb.modules.planning.service.PackagePlans;
import org.freequantdb.infrastructure.network.PeerPolicy;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;
import org.freequantdb.modules.storage.service.LocalArchiveAggregator;
import org.freequantdb.modules.storage.service.LocalPackageAdoption;
import org.freequantdb.modules.download.api.DownloadTaskApi;
import org.freequantdb.infrastructure.torrent.TorrentSessions;
import org.freequantdb.modules.transfer.service.RedundantArchiveCleanup;
import org.freequantdb.modules.transfer.service.TransferWorker;

import org.freequantdb.modules.transfer.dto.ProviderRequest;
import org.freequantdb.modules.upgrade.service.UpgradeService;
import org.freequantdb.modules.maintenance.service.MarketAudit;
import org.freequantdb.modules.maintenance.service.AuditRepair;

import org.freequantdb.modules.download.dto.TaskCommand;
import org.freequantdb.modules.validation.dto.CheckRequest;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.CountDownLatch;

/** One workbench per locked root. The owner loop and interactive controls share the same engine. */
@SuppressWarnings("unchecked")
public final class ResidentWorkbench {
    @org.springframework.stereotype.Component
    public record Services(
            AsyncOperations asyncOperations,
            AuthoredPackage authoredPackage,
            CatalogEdits catalogEdits,
            CatalogInspection catalogInspection,
            CatalogMirrorSync catalogMirrorSync,
            CatalogPackageHash catalogPackageHash,
            CatalogSources catalogSources,
            DownloadManagement downloadManagement,
            ExecutionRouter executionRouter,
            JobScheduler jobScheduler,
            LocalArchiveAggregator localArchiveAggregator,
            LocalPackageAdoption localPackageAdoption,
            LocalPackageRemoval localPackageRemoval,
            MarketDefinitions marketDefinitions,
            OverviewSnapshot overviewSnapshot,
            PackagePlans packagePlans,
            PeerPolicy peerPolicy,
            RedundantArchiveCleanup redundantArchiveCleanup,
            DatasetRegistryApi registryStorage,
            DownloadTaskApi taskStorage,
            TorrentSessions torrentSessions,
            TransferWorker transferWorker,
            UpgradeService upgradeService,
            WorkbenchViews workbenchViews,
            WorkerProcesses workerProcesses) {}

    private final Services services;

    private final MarketAudit audits;
    private final AuditRepair repairs;
    private final LocalRuntime runtime;
    private final LocalRuntime.Root root;
    private final ForegroundTransfer.Engine engine;
    private final CountDownLatch stop;

    ResidentWorkbench(LocalRuntime runtime, LocalRuntime.Root root, ForegroundTransfer.Engine engine, CountDownLatch stop,
                      MarketAudit audits, AuditRepair repairs,
            Services services) {
        this.services = services;
        this.audits = audits;
        this.repairs = repairs;
        this.runtime = runtime;
        this.root = root;
        this.engine = engine;
        this.stop = stop;
    }

    public void shutdown() { stop.countDown(); }

    public Map<String,Object> context() {
        var args = new HashMap<String,Object>();
        args.put("authorized", engine.ids());
        args.put("session", engine.activeSession());
        args.put("workspace", engine.scheduler);
        return args;
    }

    private Map<String,Object> request() {
        var args = context();
        args.put("root",root.path());
        args.put("primary",root.primary());
        args.put("default_source",root.defaultSource());
        args.put("scheduler",engine.scheduler);
        args.put("execution_config", services.executionRouter().config(root.readSettings()));
        return args;
    }

    public Map<String,Object> settings() {
        var result = new LinkedHashMap<String,Object>();
        var visible = new LinkedHashMap<>(root.readSettings());
        visible.remove("source_adapters");
        result.put("settings", visible);
        result.put("default_catalog_source",root.defaultSource());
        result.put("data_dir",root.cachedPath());
        result.put("subscriptions",services.registryStorage().registrySubscriptions(root.readDatabaseArgs(Map.of())));
        return result;
    }

    public Map<String,Object> activity(boolean failed) {
        Map<String,Object> result = new HashMap<>(((Map<String,Object>) services.taskStorage().taskActivity(root.readDatabaseArgs(Map.of("include_failed",failed)))));
        var active = new HashSet<>((List<String>)context().get("authorized"));
        result.put("ids",((List<?>)result.get("ids")).stream().filter(active::contains).toList());
        return result;
    }

    public Object overview(boolean summary, boolean activity, boolean includeRuntime, String generation) {
        var args = request();
        args.put("readonly",true);
        args.put("history",true);
        args.put("activity",false);
        Map<String,Object> snapshot = services.overviewSnapshot().overviewRead(args);
        var status = new LinkedHashMap<>((Map<String,Object>)snapshot.get("status"));
        var data = (Map<String,Object>)snapshot.get("summary");
        if (!summary) {
            if (activity) status.put("activity",activity(true));
            if (data != null && !Objects.equals(generation,status.get("generation"))) status.put("summary",data);
            return status;
        }
        var result = new LinkedHashMap<>(data == null ? services.workbenchViews().emptySummary(LocalDate.now()) : data);
        if (includeRuntime) result.put("runtime", runtimeView());
        else status.put("activity", activity(true));
        result.put("snapshot",status);
        return result;
    }

    public Map<String,Object> runtimeView() {
        return runtimeView(false);
    }

    public Map<String,Object> runtimeView(boolean includeTransfers) {
        var result = settings();
        var sharing = engine.sharing();
        String session = engine.activeSession();
        if (includeTransfers) {
            synchronized (engine.binding) {
                sharing = engine.sharing();
                session = engine.activeSession();
                List<?> rows = session == null ? List.of() : services.torrentSessions().transfers(session);
                result.put("transfers",rows);
                if (session != null) {
                    Map<String,Object> listener = services.torrentSessions().listener(session);
                    result.put("listen_port",listener.get("listen_port"));
                    result.put("listening",listener.get("listening"));
                }
                result.put("provider",sharing.enabled());
                result.put("provider_parent_pid",sharing.parent());
                result.put("provision",sharing.provision());
                result.put("provider_issues",sharing.issues());
                result.putAll(((Map<String,Object>) services.downloadManagement().downloadsRuntimeTotals(Map.of("rows",rows))));
                result.putAll(session == null
                        ? ((Map<String,Object>) services.peerPolicy().peersUploadLimit(Map.of("receiving",false,"seed_limit",((Map<?,?>)result.get("settings")).get("upload_limit"))))
                        : ((Map<String,Object>) services.torrentSessions().sessionUploadPolicy(Map.of("session",session))));
            }
            return result;
        }
        result.put("provider",sharing.enabled());
        result.put("provider_parent_pid",sharing.parent());
        result.put("provision",sharing.provision());
        result.put("provider_issues",sharing.issues());
        if (session != null) {
            try {
                result.putAll(services.torrentSessions().runtimeSummary(session));
                return result;
            } catch (IllegalArgumentException closed) {
                // Session closed concurrently during a listener rebind; fall through to idle totals.
            }
        }
        result.put("peer_connections", 0);
        result.put("download_rate", 0L);
        result.put("upload_rate", 0L);
        result.putAll(((Map<String,Object>) services.peerPolicy().peersUploadLimit(Map.of(
                "receiving",false,"seed_limit",((Map<?,?>)result.get("settings")).get("upload_limit")))));
        return result;
    }

    public Map<String,Object> uploadPeers() {
        String session = engine.activeSession();
        if (session == null) {
            return Map.of(
                    "peers", List.of(), "machine_count", 0, "connection_count", 0, "total_upload_rate", 0L,
                    "download_peers", List.of(), "download_machine_count", 0, "download_connection_count", 0, "total_download_rate", 0L);
        }
        try {
            return services.torrentSessions().uploadPeers(session);
        } catch (IllegalArgumentException closed) {
            return Map.of(
                    "peers", List.of(), "machine_count", 0, "connection_count", 0, "total_upload_rate", 0L,
                    "download_peers", List.of(), "download_machine_count", 0, "download_connection_count", 0, "total_download_rate", 0L);
        }
    }

    public Map<String,Object> scanSupplyPeers(Map<String,Object> body) {
        String session = engine.activeSession();
        if (session == null) {
            return Map.of(
                    "discovery", false, "dht_nodes", 0L, "candidates", List.of(),
                    "machine_count", 0, "scopes_scanned", 0,
                    "note", "当前 BT 会话未启动，请先开启共享或发起下载后再扫描。");
        }
        List<String> scopes = new ArrayList<>();
        if (body != null && body.get("scopes") instanceof List<?> raw) {
            for (Object item : raw) {
                if (item instanceof String s && !s.isBlank() && scopes.size() < 16) scopes.add(s.trim());
            }
        }
        try {
            return services.torrentSessions().scanSupplyPeers(session, scopes);
        } catch (IllegalArgumentException closed) {
            return Map.of(
                    "discovery", false, "dht_nodes", 0L, "candidates", List.of(),
                    "machine_count", 0, "scopes_scanned", 0,
                    "note", "当前 BT 会话已关闭，请重试。");
        }
    }

    public Map<String,Object> startProvider(ProviderRequest request) {
        return providerView(engine.startProvider(request));
    }

    public Map<String,Object> stopProvider(Long parentPid) {
        return providerView(engine.stopProvider(parentPid));
    }

    private Map<String,Object> providerView(ForegroundTransfer.Engine.ProviderResult result) {
        var view = runtimeView(true);
        view.put("provider",result.enabled());
        view.put("enabled",result.enabled());
        view.put("provision",result.provision());
        view.put("service_running",true);
        return view;
    }

    public Object status() {
        var result = runtimeView(true);
        synchronized (engine) {
            result.put("management", Map.of("priority", engine.peer(false, PeerChange.LIST, Map.of())));
        }
        result.put("data_root_in_use",true);
        result.put("service_running", stop.getCount() > 0);
        result.put("datasets",services.registryStorage().registryDatasets(root.databaseArgs(Map.of())));
        var args = context();
        args.put("tasks",services.taskStorage().taskList(root.databaseArgs(Map.of())));
        result.put("tasks",services.transferWorker().downloadsTaskViews(args));
        return result;
    }

    public synchronized Map<String,Object> storage(boolean browse, Object value) {
        if (!(value instanceof String text) || text.isBlank() || !Path.of(text).isAbsolute())
            throw new IllegalArgumentException("请选择绝对路径。");
        try {
            Path path = Path.of(text).normalize();
            if (browse) {
                Path folder = path.toRealPath();
                var directories = new TreeSet<String>();
                var files = new TreeSet<String>();
                try (var children = Files.list(folder)) {
                    children.filter(child -> !Files.isSymbolicLink(child)).forEach(child ->
                            (Files.isDirectory(child) ? directories : files).add(child.getFileName().toString()));
                }
                var result = new LinkedHashMap<String,Object>();
                result.put("path",folder.toString());
                result.put("parent",folder.getParent() == null ? null : folder.getParent().toString());
                result.put("separator",folder.getFileSystem().getSeparator());
                result.put("directories",directories);
                result.put("files",files);
                return result;
            }
            if (System.getenv("FQDB_DATA_DIR") != null)
                throw new IllegalArgumentException("当前数据根由 FQDB_DATA_DIR 指定。");
            Path current = Path.of(root.path()).toRealPath();
            Path ancestor = path;
            while (ancestor != null && !Files.exists(ancestor)) ancestor = ancestor.getParent();
            if (ancestor == null) throw new IllegalArgumentException("目录不可用。");
            Path target = ancestor.toRealPath().resolve(ancestor.relativize(path));
            if (current.equals(target)) {
                root.select();
                var unchanged = new LinkedHashMap<String,Object>();
                unchanged.put("data_dir", root.path());
                unchanged.put("url", null);
                return unchanged;
            }
            if (current.startsWith(target) || target.startsWith(current))
                throw new IllegalArgumentException("请选择独立的数据目录。");
            var next = runtime.open(target.toString(),null);
            Map<String,Object> started = services.asyncOperations().await(services.workerProcesses().workerStart(Map.of("root",next.path(),"port",0)));
            var endpoint = (Map<String,Object>)started.get("endpoint");
            Map<String,Object> ticket = next.exchange(endpoint, "/api/action/gateway_open", Map.of());
            next.select();
            return Map.of("url",endpoint.get("url") + "/?session=" + ticket.get("session_id"),"data_dir",next.path());
        } catch (java.io.IOException error) {
            throw new IllegalArgumentException("无法访问数据目录。",error);
        }
    }

    public Object desktop(boolean choose) {
        return choose ? DesktopFolders.choose(Path.of(root.path())) : DesktopFolders.open(Path.of(root.path(), "data"));
    }

    public Object layout(boolean local) {
        var paths = new LinkedHashMap<String,Object>();
        Path rootPath = Path.of(root.path());
        for (String name : List.of("data","catalog","state","staging","imports","logs")) {
            Path path = Path.of(root.path(),Set.of("data","catalog").contains(name) ? "" : ".state",name);
            paths.put(name,Map.of("path",path.toString(),"exists",Files.isDirectory(path)));
        }
        var mount = MountedStorage.inspect(rootPath).toMap();
        var exec = services.executionRouter().config(root.readSettings());
        var execMap = new LinkedHashMap<>(exec.toPublicMap());
        boolean remoteActive = ExecutionRouter.shouldExecuteRemotely(exec, rootPath);
        execMap.put("effective_mode", remoteActive ? ExecutionConfig.MODE_SSH : ExecutionConfig.MODE_LOCAL);
        execMap.put("local_filesystem_bypass", exec.isSsh() && !remoteActive);
        var result = new LinkedHashMap<String, Object>();
        result.put("data_dir", root.path());
        result.put("paths", paths);
        result.put("layout", "current");
        result.put("format_version", 2);
        result.put("storage_can_switch", local && System.getenv("FQDB_DATA_DIR") == null);
        result.put("default_data_dir", LocalRuntime.defaultDirectory());
        result.put("desktop_choose", local && DesktopFolders.available());
        result.put("desktop_open", local && DesktopFolders.canOpen());
        result.put("mount", mount);
        result.put("execution", execMap);
        result.put("worker_version", services.executionRouter().currentVersion());
        return result;
    }

    public Object executionTest(Map<String, Object> body) {
        var merged = new LinkedHashMap<>(root.readSettings());
        if (body != null) {
            for (String key : List.of("execution_mode", "ssh_host", "ssh_port", "ssh_user", "ssh_key_path",
                    "ssh_use_agent", "remote_root", "worker_path", "worker_java_path", "io_concurrency")) {
                if (body.containsKey(key)) merged.put(key, body.get(key));
            }
        }
        var exec = services.executionRouter().config(merged);
        return services.executionRouter().probe(exec, Path.of(root.path()));
    }

    public Object executionInstallWorker(Map<String, Object> body) {
        var merged = new LinkedHashMap<>(root.readSettings());
        if (body != null) {
            for (String key : List.of("execution_mode", "ssh_host", "ssh_port", "ssh_user", "ssh_key_path",
                    "ssh_use_agent", "remote_root", "worker_path", "worker_java_path", "io_concurrency")) {
                if (body.containsKey(key)) merged.put(key, body.get(key));
            }
        }
        var exec = services.executionRouter().config(merged);
        Path jar = ExecutionRouter.currentJarPath();
        if (jar == null) {
            throw new IllegalArgumentException("无法定位当前运行的 fqdb-core.jar，请手动上传 Worker JAR。");
        }
        try {
            return services.executionRouter().installWorker(exec, jar);
        } catch (java.io.IOException error) {
            throw new IllegalStateException("安装远程 Worker 失败：" + error.getMessage(), error);
        }
    }

    public Object packageDetails(String path) {
        var args = request();
        args.put("readonly", true);
        args.put("path", path);
        return services.asyncOperations().await(services.catalogInspection().workbenchPackage(args)).get("value");
    }

    public Object browse(Map<String,Object> params) {
        var args = request();
        args.put("readonly", true);
        args.put("scope", org.freequantdb.modules.catalog.model.CatalogManifest.requireScope(params));
        var filters = new HashMap<>(params);
        filters.put("start", params.get("start_date"));
        filters.put("end", params.get("end_date"));
        filters.putIfAbsent("offset", 0);
        filters.putIfAbsent("limit", 40);
        args.put("filters", filters);
        return services.asyncOperations().await(services.catalogInspection().scopeBrowse(args)).get("value");
    }

    public Map<String,Object> check(CheckRequest scope) throws java.io.IOException {
        return audits.check(Path.of(root.path()),root.primary(),scope);
    }

    public Map<String,Object> repair(Map<String,Object> report, boolean dryRun) throws java.io.IOException {
        synchronized (engine) {
            var result = repairs.repair(Path.of(root.path()),report,dryRun);
            if (!dryRun) engine.authorize((List<String>)result.get("task_ids"), true);
            return result;
        }
    }

    private Map<String,Object> request(Map<String,Object> body) {
        var args = request();
        args.put("body", body);
        return args;
    }

    public enum Download { RANGE, PACKAGE, SDK }

    public Object enqueue(Download kind, Map<String,Object> body) {
        synchronized (engine) {
            var args = request(body);
            var plans = services.packagePlans();
            var job = switch (kind) {
                case RANGE -> plans.catalogEnqueue(args);
                case PACKAGE -> plans.downloadPackage(args);
                case SDK -> plans.sdkEnqueue(args);
            };
            var result = (Map<String,Object>) services.asyncOperations().await(job).get("value");
            engine.authorize((List<String>) result.get("task_ids"), true);
            if (result.get("aggregated_count") instanceof Number n && n.intValue() > 0) {
                engine.rescan = true;
                engine.inventoryChanged();
            }
            return result;
        }
    }

    public Object historyRemove(String id) {
        return services.taskStorage().removeTaskHistory(root.databaseArgs(Map.of("id", id)));
    }

    public Object historyClear() {
        return services.taskStorage().clearTaskHistory(root.databaseArgs(Map.of()));
    }

    public Object peer(boolean nodes, PeerChange change, Map<String,Object> body) {
        return engine.peer(nodes, change, body);
    }

    public enum PeerChange { LIST, SET, REMOVE, ENABLE }

    public ResidentNetwork network() { return engine.network; }

    public String networkSession(boolean start) {
        synchronized (engine) {
            return start ? engine.session() : engine.activeSession();
        }
    }

    public Object overviewRefresh(Map<String,Object> body) {
        var args = request(body);
        args.put("force",true);
        args.put("adopt",true);
        args.put("history",true);
        args.put("readonly",true);
        args.put("activity",false);
        args.put("_session_supplier", (java.util.function.Supplier<String>) engine::activeSession);
        args.put("_on_inventory_mutated", (Runnable) () -> {
            synchronized (engine) {
                engine.rescan = true;
            }
            engine.inventoryChanged();
        });
        args.put("_on_authorize", (java.util.function.Consumer<List<String>>) ids -> {
            if (ids != null && !ids.isEmpty()) {
                synchronized (engine) {
                    engine.authorize(ids, true);
                }
            }
        });
        return services.overviewSnapshot().overviewStatus(args);
    }

    public Object transferStates(Map<String,Object> body) {
        var args = request(body);
        args.put("ids",taskIds(body));
        return services.transferWorker().selectedStates(root.databaseArgs(args));
    }

    public Object register(Map<String,Object> body) {
        if (body.get("frequencies") instanceof List<?> && body.get("market_contract") == null) {
            throw new IllegalArgumentException("Register each dataset per canonical scope without legacy frequencies");
        }
        String rawScope = body.get("scope") instanceof String s && !s.isBlank()
                ? s : (body.get("id") instanceof String id && !id.isBlank() ? id : null);
        String scope = org.freequantdb.modules.catalog.model.CatalogManifest.validateScope(rawScope);
        Object rawFields = body.get("fields");
        Collection<?> fieldNames;
        if (rawFields instanceof Map<?, ?> map && !map.isEmpty()) fieldNames = map.keySet();
        else if (rawFields instanceof List<?> list && !list.isEmpty()) fieldNames = list;
        else throw new IllegalArgumentException("Invalid dataset descriptor: fields must be non-empty");
        if (body.get("primary_key") instanceof List<?> keys && !keys.isEmpty() && !fieldNames.containsAll(keys))
            throw new IllegalArgumentException("Invalid dataset descriptor: primary_key columns must exist in fields");
        var schema = new LinkedHashMap<>(body);
        schema.put("id", scope);
        schema.put("scope", scope);
        services.registryStorage().registryRegister(root.databaseArgs(Map.of("id", scope, "body", schema)));
        return services.registryStorage().registryDataset(root.databaseArgs(Map.of("id", scope)));
    }

    public Map<String,Object> subscribe(Map<String,Object> body) {
        return engine.subscriptions.subscribe(body, root.primary());
    }

    public Map<String,Object> unsubscribe(Map<String,Object> body) {
        return engine.subscriptions.remove((String) body.get("id"));
    }

    public Object plan(Map<String,Object> body) {
        var args = request(body);
        return services.asyncOperations().await(services.packagePlans().catalogPlan(args)).get("value");
    }

    public Object catalogRefresh(Map<String,Object> body) {
        var result = root.refresh(body.get("source"));
        engine.inventoryChanged();
        return result;
    }

    public Object catalogImport(Map<String,Object> body) {
        var args = request(body);
        args.put("source",body.get("source"));
        args.put("relative",body.get("relative"));
        var result = services.asyncOperations().await(services.catalogEdits().catalogImportFiles(args)).get("value");
        engine.inventoryChanged();
        return result;
    }

    public Object verifyHash(String path) {
        var args = request();
        args.put("path", path);
        return services.asyncOperations().await(services.catalogPackageHash().verifyHash(args)).get("value");
    }

    public Object inspect(Map<String,Object> body, boolean single) {
        var args = request(body);
        args.put("path",body.get("catalog_path"));
        args.put("deep",single || Boolean.TRUE.equals(body.get("deep")));
        var report = (Map<?,?>)services.asyncOperations().await(services.catalogInspection().inspectFiles(args)).get("value");
        if (!single) return report;
        if (!(report.get("packages") instanceof List<?> packages) || packages.size() != 1)
            throw new IllegalArgumentException("Expected a visible package");
        return packages.get(0);
    }

    public Object removeLocal(Map<String,Object> body, boolean preview) {
        var args = request(body);
        args.put("scope", body.get("scope"));
        args.put("ids", body.get("ids"));
        var removal = services.localPackageRemoval();
        if (preview) return services.asyncOperations().await(removal.previewPackages(args));
        synchronized (engine) {
            // Session and authorization may have changed while waiting for a transfer commit.
            args.putAll(context());
            try {
                return services.asyncOperations().await(removal.deletePackages(args));
            } finally {
                // A failed transaction may have detached native seeds before restoring the files.
                engine.rescan = true;
                engine.inventoryChanged();
            }
        }
    }

    public Object source(Map<String,Object> body) {
        var args = request(body);
        args.put("source",body.get("source"));
        args.put("activate",true);
        var result = services.asyncOperations().await(services.catalogSources().catalogRefresh(args)).get("value");
        engine.inventoryChanged();
        return result;
    }

    public Object editSource(Map<String,Object> body, boolean remove) {
        var args = request(body);
        for (String key : List.of("source","previous","make_default"))
            if (body.containsKey(key)) args.put(key,body.get(key));
        return (remove ? services.asyncOperations().await(services.catalogSources().removeSource(args)) : services.asyncOperations().await(services.catalogSources().saveSource(args))).get("value");
    }

    public Object jobs(Map<String,Object> body) {
        int offset = body.get("offset") instanceof Number n ? Math.max(0, n.intValue()) : 0;
        int limit = body.get("limit") instanceof Number n ? Math.max(1, Math.min(50, n.intValue())) : 50;
        var page = services.jobScheduler().listPage(engine.scheduler, offset, limit);
        return Map.of("jobs", page.jobs(), "total", page.total(), "offset", page.offset(), "limit", page.limit());
    }

    public Object jobCancel(Map<String,Object> body) {
        services.jobScheduler().cancel(engine.scheduler, (String) body.get("id"));
        return services.jobScheduler().get(engine.scheduler, (String) body.get("id"));
    }

    public Object jobStatus(Map<String,Object> body) {
        return services.jobScheduler().get(engine.scheduler, (String) body.get("id"));
    }

    public Object jobSubmit(Map<String,Object> body) {
        if ("verify_publication".equals(body.get("kind"))) {
            if (!(body.get("args") instanceof Map<?,?> submission)
                    || !(submission.get("identities") instanceof List<?> ids) || ids.isEmpty()
                    || ids.size() > 4096 || ids.stream().anyMatch(value ->
                    !(value instanceof String id) || !id.matches("[0-9a-f]{40}")))
                throw new IllegalArgumentException("Invalid publication identities");
            return services.jobScheduler().submit(engine.scheduler, JobScheduler.Kind.verify_publication,
                    Map.of("identities", List.copyOf(ids)));
        }
        if (!"catalog_refresh".equals(body.get("kind"))) throw new IllegalArgumentException("Unsupported workbench job");
        return services.jobScheduler().submit(engine.scheduler, JobScheduler.Kind.catalog_refresh,
                (Map<String,Object>) body.getOrDefault("args", Map.of()));
    }

    public Object catalogSourceTest(Map<String,Object> body) {
        return services.asyncOperations().await(services.catalogMirrorSync().testMirror(Map.of("root",root.path(),"base",
                org.freequantdb.modules.catalog.model.CatalogLocation.root((String)body.get("source"))))).get("value");
    }

    public Object catalogDescribe(Map<String,Object> body) {
        var request = new LinkedHashMap<String, Object>();
        request.put("root", root.path());
        request.put("path", body.get("catalog_path"));
        request.put("source", body.get("input_path"));
        request.put("creator", "FreeQuantDB");
        if (body.get("row_date_order") != null) request.put("row_date_order", body.get("row_date_order"));
        if (body.get("daily_rows") != null) request.put("daily_rows", body.get("daily_rows"));
        var result = services.asyncOperations().await(services.authoredPackage().publicationDescribe(request)).get("value");
        engine.inventoryChanged();
        return result;
    }

    public Object configure(Map<String,Object> body) {
        Object result = engine.configure(body);
        services.executionRouter().invalidateConfig(Path.of(root.path()));
        return result;
    }

    public boolean autoSeedEnabled() {
        return Boolean.TRUE.equals(root.readSettings().get("auto_seed"));
    }

    public String currentVersion() {
        return services.upgradeService().currentVersion();
    }

    public boolean isUpgradeInProgress() {
        return services.upgradeService().isUpgradeActive(Path.of(root.cachedPath()), "1".equals(System.getenv("FQDB_CONTAINER")));
    }

    public Map<String,Object> upgradeHint() {
        return services.upgradeService().cachedHint(Path.of(root.cachedPath()), "1".equals(System.getenv("FQDB_CONTAINER")));
    }

    public Map<String,Object> upgradeStatus() {
        return services.upgradeService().status(Path.of(root.path()), root.settings(), "1".equals(System.getenv("FQDB_CONTAINER")));
    }

    public Map<String,Object> upgradeCheck(boolean force) {
        return services.upgradeService().check(Path.of(root.path()), root.settings(), "1".equals(System.getenv("FQDB_CONTAINER")), force);
    }

    public Map<String,Object> upgradeSettings(Map<String,Object> body) {
        var updates = new LinkedHashMap<String, Object>();
        if (body.containsKey("channel")) updates.put("upgrade_channel", body.get("channel"));
        if (body.containsKey("auto_upgrade")) updates.put("auto_upgrade", body.get("auto_upgrade"));
        engine.configure(updates);
        return upgradeStatus();
    }

    public Map<String,Object> upgradeStart(Map<String,Object> body, int webPort) {
        String version = body.get("version") instanceof String s && !s.isBlank() ? s.strip() : null;
        String channel = body.get("channel") instanceof String s && !s.isBlank() ? s.strip() : null;
        return services.upgradeService().startUpgrade(
                Path.of(root.path()), root.settings(), "1".equals(System.getenv("FQDB_CONTAINER")),
                webPort, version, channel, this::shutdown);
    }

    public Object control(TaskCommand command) { return engine.control(command); }

    public static List<String> taskIds(Map<String,Object> body) {
        Object raw = body.containsKey("ids") ? body.get("ids") : Collections.singletonList(body.get("id"));
        if (!(raw instanceof List<?> ids) || ids.isEmpty() || ids.stream().anyMatch(id -> !(id instanceof String s) || s.isBlank()))
            throw new IllegalArgumentException("Expected task IDs");
        return List.copyOf((List<String>)ids);
    }
}
