package org.freequantdb.runtime;

import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.infrastructure.network.PeerPolicy;
import org.freequantdb.infrastructure.torrent.TorrentSessions;
import org.freequantdb.modules.catalog.service.CatalogEdits;
import org.freequantdb.modules.catalog.service.CatalogMirrorSync;
import org.freequantdb.modules.catalog.service.CatalogSources;
import org.freequantdb.modules.download.api.DownloadTaskApi;
import org.freequantdb.modules.download.dto.TaskCommand;
import org.freequantdb.modules.download.service.DownloadManagement;
import org.freequantdb.modules.jobs.JobScheduler;
import org.freequantdb.modules.maintenance.service.AuditRepair;
import org.freequantdb.modules.maintenance.service.LocalPackageRemoval;
import org.freequantdb.modules.maintenance.service.MarketAudit;
import org.freequantdb.modules.market.service.MarketDefinitions;
import org.freequantdb.modules.planning.service.CatalogInspection;
import org.freequantdb.modules.planning.service.OverviewSnapshot;
import org.freequantdb.modules.planning.service.PackagePlans;
import org.freequantdb.modules.publication.model.AuthoredPackage;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;
import org.freequantdb.modules.storage.service.LocalArchiveAggregator;
import org.freequantdb.modules.storage.service.LocalPackageAdoption;
import org.freequantdb.modules.transfer.dto.ProviderRequest;
import org.freequantdb.modules.transfer.service.RedundantArchiveCleanup;
import org.freequantdb.modules.transfer.service.TransferWorker;
import org.freequantdb.modules.upgrade.service.UpgradeService;
import org.freequantdb.modules.validation.dto.CheckRequest;
import org.freequantdb.modules.validation.service.CatalogPackageHash;

/**
 * Facade for one locked data-root workbench. Coordinates transfer/seeding runtime state while
 * delegating catalog/overview operations to {@link WorkbenchCatalogOps} and storage/execution/
 * upgrade operations to {@link WorkbenchExecutionOps}.
 */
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
    private final LocalRuntime.Root root;
    private final ForegroundTransfer.Engine engine;
    private final CountDownLatch stop;
    private final WorkbenchExecutionOps executionOps;
    private final WorkbenchCatalogOps catalogOps;

    ResidentWorkbench(LocalRuntime runtime, LocalRuntime.Root root, ForegroundTransfer.Engine engine, CountDownLatch stop,
                      MarketAudit audits, AuditRepair repairs, Services services) {
        this.services = services;
        this.audits = audits;
        this.repairs = repairs;
        this.root = root;
        this.engine = engine;
        this.stop = stop;
        this.executionOps = new WorkbenchExecutionOps(runtime, root, engine, services);
        this.catalogOps = new WorkbenchCatalogOps(
                root, engine, services, this::request, this::context, this::runtimeView, this::activity);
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
        args.put("root", root.path());
        args.put("primary", root.primary());
        args.put("default_source", root.defaultSource());
        args.put("scheduler", engine.scheduler);
        args.put("execution_config", services.executionRouter().config(root.readSettings()));
        return args;
    }

    private Map<String,Object> request(Map<String,Object> body) {
        var args = request();
        args.put("body", body);
        return args;
    }

    public Map<String,Object> settings() {
        var result = new LinkedHashMap<String,Object>();
        var visible = new LinkedHashMap<>(root.readSettings());
        visible.remove("source_adapters");
        result.put("settings", visible);
        result.put("default_catalog_source", root.defaultSource());
        result.put("data_dir", root.cachedPath());
        result.put("subscriptions", services.registryStorage().registrySubscriptions(root.readDatabaseArgs(Map.of())));
        return result;
    }

    public Map<String,Object> activity(boolean failed) {
        Map<String,Object> result = new HashMap<>(((Map<String,Object>) services.taskStorage()
                .taskActivity(root.readDatabaseArgs(Map.of("include_failed", failed)))));
        var active = new HashSet<>((List<String>) context().get("authorized"));
        result.put("ids", ((List<?>) result.get("ids")).stream().filter(active::contains).toList());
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
                result.put("transfers", rows);
                if (session != null) {
                    Map<String,Object> listener = services.torrentSessions().listener(session);
                    result.put("listen_port", listener.get("listen_port"));
                    result.put("listening", listener.get("listening"));
                }
                result.put("provider", sharing.enabled());
                result.put("provider_parent_pid", sharing.parent());
                result.put("provision", sharing.provision());
                result.put("provider_issues", sharing.issues());
                result.putAll(((Map<String,Object>) services.downloadManagement().downloadsRuntimeTotals(Map.of("rows", rows))));
                result.putAll(session == null
                        ? ((Map<String,Object>) services.peerPolicy().peersUploadLimit(Map.of("receiving", false, "seed_limit", ((Map<?,?>) result.get("settings")).get("upload_limit"))))
                        : ((Map<String,Object>) services.torrentSessions().sessionUploadPolicy(Map.of("session", session))));
            }
            return result;
        }
        result.put("provider", sharing.enabled());
        result.put("provider_parent_pid", sharing.parent());
        result.put("provision", sharing.provision());
        result.put("provider_issues", sharing.issues());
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
                "receiving", false, "seed_limit", ((Map<?,?>) result.get("settings")).get("upload_limit")))));
        return result;
    }

    public Map<String,Object> uploadPeers() {
        String session = engine.activeSession();
        if (session == null) return emptyUploadPeers();
        try {
            return services.torrentSessions().uploadPeers(session);
        } catch (IllegalArgumentException closed) {
            return emptyUploadPeers();
        }
    }

    private static Map<String,Object> emptyUploadPeers() {
        return Map.ofEntries(
                Map.entry("peers", List.of()),
                Map.entry("machine_count", 0),
                Map.entry("machine_count_known", true),
                Map.entry("distinct_endpoint_ip_count", 0),
                Map.entry("connection_count", 0),
                Map.entry("total_upload_rate", 0L),
                Map.entry("download_peers", List.of()),
                Map.entry("download_machine_count", 0),
                Map.entry("download_machine_count_known", true),
                Map.entry("download_distinct_endpoint_ip_count", 0),
                Map.entry("download_connection_count", 0),
                Map.entry("total_download_rate", 0L));
    }

    public Map<String,Object> scanSupplyPeers(Map<String,Object> body) {
        String session = engine.activeSession();
        if (session == null) {
            return Map.of(
                    "discovery", false, "dht_nodes", 0L, "candidates", List.of(),
                    "machine_count", 0, "machine_count_known", true, "candidate_count", 0,
                    "distinct_candidate_ip_count", 0, "scopes_scanned", 0,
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
                    "machine_count", 0, "machine_count_known", true, "candidate_count", 0,
                    "distinct_candidate_ip_count", 0, "scopes_scanned", 0,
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
        view.put("provider", result.enabled());
        view.put("enabled", result.enabled());
        view.put("provision", result.provision());
        view.put("service_running", true);
        return view;
    }

    public Object status() {
        var result = runtimeView(true);
        synchronized (engine) {
            result.put("management", Map.of("priority", engine.peer(false, PeerChange.LIST, Map.of())));
        }
        result.put("data_root_in_use", true);
        result.put("service_running", stop.getCount() > 0);
        result.put("datasets", services.registryStorage().registryDatasets(root.databaseArgs(Map.of())));
        var args = context();
        args.put("tasks", services.taskStorage().taskList(root.databaseArgs(Map.of())));
        result.put("tasks", services.transferWorker().downloadsTaskViews(args));
        return result;
    }

    public Map<String,Object> check(CheckRequest scope) throws java.io.IOException {
        return audits.check(Path.of(root.path()), root.primary(), scope);
    }

    public Map<String,Object> repair(Map<String,Object> report, boolean dryRun) throws java.io.IOException {
        synchronized (engine) {
            var result = repairs.repair(Path.of(root.path()), report, dryRun);
            if (!dryRun) engine.authorize((List<String>) result.get("task_ids"), true);
            return result;
        }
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

    public Object historyRemove(String id) { return services.taskStorage().removeTaskHistory(root.databaseArgs(Map.of("id", id))); }
    public Object historyClear() { return services.taskStorage().clearTaskHistory(root.databaseArgs(Map.of())); }
    public Object peer(boolean nodes, PeerChange change, Map<String,Object> body) { return engine.peer(nodes, change, body); }
    public enum PeerChange { LIST, SET, REMOVE, ENABLE }
    public ResidentNetwork network() { return engine.network; }

    public String networkSession(boolean start) {
        synchronized (engine) {
            return start ? engine.session() : engine.activeSession();
        }
    }

    public Object transferStates(Map<String,Object> body) {
        var args = request(body);
        args.put("ids", taskIds(body));
        return services.transferWorker().selectedStates(root.databaseArgs(args));
    }

    public Map<String,Object> subscribe(Map<String,Object> body) { return engine.subscriptions.subscribe(body, root.primary()); }
    public Map<String,Object> unsubscribe(Map<String,Object> body) { return engine.subscriptions.remove((String) body.get("id")); }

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

    public Object jobStatus(Map<String,Object> body) { return services.jobScheduler().get(engine.scheduler, (String) body.get("id")); }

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

    public Object configure(Map<String,Object> body) {
        Object result = engine.configure(body);
        services.executionRouter().invalidateConfig(Path.of(root.path()));
        return result;
    }

    public boolean autoSeedEnabled() { return Boolean.TRUE.equals(root.readSettings().get("auto_seed")); }
    public Object control(TaskCommand command) { return engine.control(command); }

    // Delegated catalog & overview operations
    public Object overview(boolean summary, boolean activity, boolean includeRuntime, String generation) {
        return catalogOps.overview(summary, activity, includeRuntime, generation);
    }
    public Object overviewRefresh(Map<String,Object> body) { return catalogOps.overviewRefresh(body); }
    public Object packageDetails(String path) { return catalogOps.packageDetails(path); }
    public Object browse(Map<String,Object> params) { return catalogOps.browse(params); }
    public Object register(Map<String,Object> body) { return catalogOps.register(body); }
    public Object plan(Map<String,Object> body) { return catalogOps.plan(body); }
    public Object catalogRefresh(Map<String,Object> body) { return catalogOps.catalogRefresh(body); }
    public Object catalogImport(Map<String,Object> body) { return catalogOps.catalogImport(body); }
    public Object verifyHash(String path) { return catalogOps.verifyHash(path); }
    public Object inspect(Map<String,Object> body, boolean single) { return catalogOps.inspect(body, single); }
    public Object removeLocal(Map<String,Object> body, boolean preview) { return catalogOps.removeLocal(body, preview); }
    public Object source(Map<String,Object> body) { return catalogOps.source(body); }
    public Object editSource(Map<String,Object> body, boolean remove) { return catalogOps.editSource(body, remove); }
    public Object catalogSourceTest(Map<String,Object> body) { return catalogOps.catalogSourceTest(body); }
    public Object catalogDescribe(Map<String,Object> body) { return catalogOps.catalogDescribe(body); }

    // Delegated storage, execution, and upgrade operations
    public Map<String,Object> storage(boolean browse, Object value) { return executionOps.storage(browse, value); }
    public Object desktop(boolean choose) { return executionOps.desktop(choose); }
    public Object layout(boolean local) { return executionOps.layout(local); }
    public Object executionTest(Map<String, Object> body) { return executionOps.executionTest(body); }
    public Object executionInstallWorker(Map<String, Object> body) { return executionOps.executionInstallWorker(body); }
    public String currentVersion() { return executionOps.currentVersion(); }
    public boolean isUpgradeInProgress() { return executionOps.isUpgradeInProgress(); }
    public Map<String,Object> upgradeHint() { return executionOps.upgradeHint(); }
    public Map<String,Object> upgradeStatus() { return executionOps.upgradeStatus(); }
    public Map<String,Object> upgradeCheck(boolean force) { return executionOps.upgradeCheck(force); }
    public Map<String,Object> upgradeSettings(Map<String,Object> body) { return executionOps.upgradeSettings(body); }
    public Map<String,Object> upgradeStart(Map<String,Object> body, int webPort) {
        return executionOps.upgradeStart(body, webPort, this::shutdown);
    }

    public static List<String> taskIds(Map<String,Object> body) {
        Object raw = body.containsKey("ids") ? body.get("ids") : Collections.singletonList(body.get("id"));
        if (!(raw instanceof List<?> ids) || ids.isEmpty() || ids.stream().anyMatch(id -> !(id instanceof String s) || s.isBlank()))
            throw new IllegalArgumentException("Expected task IDs");
        return List.copyOf((List<String>) ids);
    }
}
