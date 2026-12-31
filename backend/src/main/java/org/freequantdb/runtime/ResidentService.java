package org.freequantdb.runtime;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.modules.catalog.service.CatalogEdits;
import org.freequantdb.infrastructure.easytier.EasyTierIsolatedInstances;
import org.freequantdb.modules.planning.service.PackagePlans;
import org.freequantdb.modules.seeding.service.SeedInventory;
import org.freequantdb.modules.download.api.DownloadTaskApi;
import org.freequantdb.infrastructure.torrent.TorrentSessions;

import org.freequantdb.modules.maintenance.service.MarketAudit;
import org.freequantdb.modules.maintenance.service.AuditRepair;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.freequantdb.modules.download.api.DownloadRecoveryApi;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.PrintStream;
import java.io.BufferedReader;
import java.nio.file.Path;
import org.freequantdb.infrastructure.easytier.EasyTierIsolatedWorker;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** Foreground native owner for explicit seeding or saved subscription schedules. */
@Service
public final class ResidentService {
    private final AsyncOperations asyncOperations;
    private final CatalogEdits catalogEdits;
    private final EasyTierIsolatedInstances easyTierIsolatedInstances;
    private final PackagePlans packagePlans;
    private final SeedInventory seedInventory;
    private final DownloadTaskApi taskStorage;
    private final TorrentSessions torrentSessions;
    private final WorkerProcesses workerProcesses;
    private final ResidentNetwork.Services networkServices;
    private final ResidentWorkbench.Services workbenchServices;

    private final MarketAudit audits;
    private final AuditRepair repairs;
    private final LocalRuntime runtime;
    private final ObjectMapper json;
    private final ForegroundTransfer transfers;

    private final WorkbenchListener gateway;
    private final DownloadRecoveryApi recovery;

    public ResidentService(WorkbenchListener gateway, LocalRuntime runtime, ObjectMapper json,
                           ForegroundTransfer transfers, DownloadRecoveryApi recovery,
                           MarketAudit audits, AuditRepair repairs,
            AsyncOperations asyncOperations,
            CatalogEdits catalogEdits,
            EasyTierIsolatedInstances easyTierIsolatedInstances,
            PackagePlans packagePlans,
            SeedInventory seedInventory,
            DownloadTaskApi taskStorage,
            TorrentSessions torrentSessions,
            WorkerProcesses workerProcesses,
            ResidentNetwork.Services networkServices,
            ResidentWorkbench.Services workbenchServices) {
        this.asyncOperations = asyncOperations;
        this.catalogEdits = catalogEdits;
        this.easyTierIsolatedInstances = easyTierIsolatedInstances;
        this.packagePlans = packagePlans;
        this.seedInventory = seedInventory;
        this.taskStorage = taskStorage;
        this.torrentSessions = torrentSessions;
        this.workerProcesses = workerProcesses;
        this.networkServices = networkServices;
        this.workbenchServices = workbenchServices;
        this.audits = audits;
        this.repairs = repairs;
        this.recovery = recovery;
        this.transfers = transfers;
        this.gateway = gateway;
        this.runtime = runtime;
        this.json = json;
    }

    @SuppressWarnings("unchecked")
    public void overlay(String raw, BufferedReader input, PrintStream output) throws IOException, InterruptedException {
        var options = json.readValue(raw,Map.class);
        String instance = ((String) easyTierIsolatedInstances.instanceInit(Map.of("directory",options.get("instance_dir"))));
        var root = runtime.open(Path.of(instance,"data-root").toString(),
                Map.of("registry",Path.of(instance,"selection.json").toString()));
        try (var lock = root.lock(); var engine = transfers.new Engine(root)) {
            engine.settings.put("overlay",options.get("virtual_ip"));
            engine.settings.put("discovery",false);
            var session = Map.<String,Object>of("session",engine.session());
            Map<String,Object> listener = torrentSessions.listener((String) session.get("session"));
            if (!(listener.get("overlay_endpoint") instanceof List<?> endpoint)
                    || !endpoint.get(0).equals(options.get("virtual_ip")))
                throw new IOException("Unexpected EasyTier listener");
            if (Boolean.TRUE.equals(options.get("public")))
                torrentSessions.btSessionApply(Map.of("session",engine.session(),"settings",Map.of("enable_ip_notifier",false)));
            output.println(json.writeValueAsString(Map.of("ip",endpoint.get(0),"port",endpoint.get(1),
                    "listener_pid",listener.get("pid"))));
            output.flush();
            String authorization = input.readLine();
            if (authorization == null) return;
            Map<?,?> first = json.readValue(authorization,Map.class);
            engine.overlayPeers(EasyTierIsolatedWorker.peers(List.of(), first == null ? Map.of() : first));
            if (options.get("catalog") instanceof String source)
                asyncOperations.await(catalogEdits.catalogImportFiles(Map.of("root",root.path(),"primary",root.primary(),"source",source)));
            var pending = new LinkedHashSet<Object>();
            if (options.get("package") instanceof String descriptor) {
                var enrolled = (Map<?,?>)asyncOperations.await(packagePlans.downloadPackage(Map.of("root",root.path(),
                        "primary",root.primary(),"authorized",List.of(),"body",Map.of("catalog_path",descriptor)))).get("value");
                var ids = (List<String>)enrolled.get("task_ids");
                pending.addAll(ids);
                engine.authorize(ids,true);
            }
            var commands = new ArrayBlockingQueue<Optional<String>>(128);
            Thread reader = new Thread(() -> {
                try {
                    for (String line; (line = input.readLine()) != null;) commands.put(Optional.of(line));
                } catch (IOException ignored) {
                    // The namespace owner closes the pipe when withdrawing authorization.
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                } finally {
                    if (!commands.offer(Optional.empty())) { commands.clear(); commands.offer(Optional.empty()); }
                }
            },"fqdb-overlay-control");
            reader.setDaemon(true);
            reader.start();
            engine.seeding = true;
            Map<String,Object> inventory = root.scanSeeds(engine.settings);
            try {
                while (true) {
                    var command = commands.poll(200,TimeUnit.MILLISECONDS);
                    if (command != null && command.isEmpty()) break;
                    if (command != null) engine.overlayPeers(EasyTierIsolatedWorker.peers(
                            (List<Map<String,Object>>)engine.settings.get("peer_nodes"), json.readValue(command.get(),Map.class)));
                    if (!endpoint.equals(torrentSessions.listener((String) session.get("session")).get("overlay_endpoint")))
                        throw new IOException("EasyTier listener changed");
                    engine.tick();
                    if (engine.retireCompleted()) {
                        release(inventory);
                        inventory = root.scanSeeds(engine.settings);
                    }
                    Map<String,Object> state = ((Map<String,Object>) seedInventory.reconcileInventory(root.databaseArgs(Map.of("root",root.path(),
                            "session",engine.session(),"snapshot",inventory.get("snapshot"),"verifying",List.of(),
                            "authorized",engine.ids(),"blocked",List.of(),"automatic",true))));
                    if (!((Map<?,?>)state.get("issues")).isEmpty()) throw new IOException("Overlay seed reconciliation failed");
                    if (pending.isEmpty()) continue;
                    List<?> rows = ((List<?>) taskStorage.taskByIds(root.databaseArgs(Map.of("ids",List.copyOf(pending)))));
                    if (rows.size() != pending.size()) throw new IOException("Unknown overlay task");
                    var result = EasyTierIsolatedWorker.events(rows,pending);
                    for (Object event : (List<?>)result.get("events")) output.println(json.writeValueAsString(event));
                    output.flush();
                    if (result.containsKey("error")) throw new IOException((String)result.get("error"));
                }
            } finally { release(inventory); }
        }
    }

    public void run(String[] args, PrintStream output) throws IOException, InterruptedException {
        if ((args.length != 2 && args.length != 4) || !"run".equals(args[1])
                || args.length == 4 && !Set.of("-d","--data-dir").contains(args[2]))
            throw new IllegalArgumentException("Usage: provider|service run [-d DIRECTORY]");
        var root = runtime.open(args.length == 4 ? args[3] : null,null);
        var stop = new CountDownLatch(1);
        var done = new CountDownLatch(1);
        var shutdown = new Thread(() -> {
            stop.countDown();
            try { done.await(15, TimeUnit.SECONDS); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }, "fqdb-provider-stop");
        Runtime.getRuntime().addShutdownHook(shutdown);
        try (var lock = root.lock();
             var database = org.freequantdb.infrastructure.sqlite.ResidentConnections.open(root.database())) {
            boolean scheduled = "service".equals(args[0]);
            boolean container = "1".equals(System.getenv("FQDB_CONTAINER"));
            int port = 0;
            if (scheduled) {
                if (container) {
                    Map<String,Object> ports = ((Map<String,Object>) workerProcesses.containerPrepare(Map.of("root",root.path())));
                    port = ((Number)ports.get("web")).intValue();
                } else port = Integer.parseInt(System.getenv().getOrDefault("FQDB_WEB_PORT","0"));
            }
            try (var engine = transfers.new Engine(root);
                 var network = scheduled ? new ResidentNetwork(root,engine.scheduler,networkServices) : null) {
                engine.network = network;
                if (network != null) network.bindSharingPort(engine::activeSharingPort);
                String initial = System.getenv("FQDB_INITIAL_LISTEN");
                if (scheduled && !container && initial != null)
                    engine.configure(Map.of("listen",initial));
                engine.seeding = !scheduled || Boolean.TRUE.equals(engine.settings.get("auto_seed"));
                if (engine.seeding) engine.session();
                if (scheduled) {
                    network.restore(engine.settings);
                    engine.authorize(recovery.unfinished(Path.of(root.path())),true);
                    workbenchServices.upgradeService().onStartup(Path.of(root.path()));
                }
                engine.publishSharing();
                if (scheduled) engine.subscriptions.activate();
                Thread startupAdoption = new Thread(() -> {
                    try {
                        Path rootPath = Path.of(root.path());
                        var execConfig = workbenchServices.executionRouter().config(root.readSettings());
                        var adopted = workbenchServices.localPackageAdoption()
                                .adoptAll(rootPath, null, null, null, execConfig, null);
                        var aggregated = workbenchServices.localArchiveAggregator()
                                .aggregateAll(rootPath, execConfig);
                        boolean cleaned = false;
                        for (var aggItem : aggregated.aggregated()) {
                            var cleanup = workbenchServices.redundantArchiveCleanup()
                                    .cleanupCoveredChildren(rootPath, engine.activeSession(), aggItem.entry());
                            if (cleanup.cleaned()) cleaned = true;
                        }
                        if (adopted.changed() || aggregated.changed() || cleaned) {
                            synchronized (engine) {
                                engine.rescan = true;
                            }
                            engine.inventoryChanged();
                        }
                    } catch (Exception error) {
                        System.err.println("Startup local package adoption failed: " + error.getMessage());
                    }
                }, "fqdb-local-adoption");
                startupAdoption.setDaemon(true);
                startupAdoption.start();
                try (var http = scheduled ? gateway.start(root, new ResidentWorkbench(runtime,root,engine,stop,audits,repairs,workbenchServices), port, container) : null) {
                    int actualPort = scheduled ? (gateway.boundPort() > 0 ? gateway.boundPort() : port) : 0;
                    runOwner(root,engine,!scheduled,stop,output,actualPort, container);
                } finally {
                    startupAdoption.interrupt();
                }
            }
        } finally {
            done.countDown();
            try { Runtime.getRuntime().removeShutdownHook(shutdown); }
            catch (IllegalStateException alreadyStopping) { /* signal handler is already running */ }
        }
    }

    @SuppressWarnings("unchecked")
    private void runOwner(LocalRuntime.Root root, ForegroundTransfer.Engine engine,
                          boolean manual, CountDownLatch stop, PrintStream output, int webPort, boolean container)
            throws IOException, InterruptedException {
        long started = System.nanoTime(), nextScan = started, nextSchedule = started;
        Map<String,Object> inventory = null;
        boolean reported = false;
        long nextReconcile = started;
        try {
            while (stop.getCount() != 0) {
                root.cachedPath();
                long now = System.nanoTime();
                if (!manual && now >= nextSchedule) {
                    var scheduled = engine.subscriptions.tick(root.defaultSource());
                    synchronized (engine) {
                        engine.authorize(scheduled.queued(),false);
                        engine.authorize(scheduled.resume(),true);
                        if (scheduled.rescan()) {
                            engine.rescan = true;
                            engine.inventoryChanged();
                        }
                    }
                    nextSchedule = now + TimeUnit.SECONDS.toNanos(1);
                    boolean idle;
                    synchronized (engine) { idle = engine.ids().isEmpty(); }
                    workbenchServices.upgradeService().tick(
                            Path.of(root.cachedPath()), engine.settings, container, webPort, idle, stop::countDown);
                }
                Map<String,Object> scan = null;
                Map<String,Object> state;
                synchronized (engine) {
                    if (engine.providerParent != null && !WorkerProcesses.alive(engine.providerParent))
                        engine.stopProvider(engine.providerParent);
                    if (engine.rescan) {
                        nextScan = now;
                        engine.rescan = false;
                    }
                    if (engine.seeding && inventory == null) engine.session();
                    state = engine.tick();
                    if (engine.retireCompleted()) nextScan = now;
                    if (engine.seeding && (inventory == null || now >= nextScan))
                        scan = new HashMap<>(engine.settings);
                }
                // Scans can block on thousands of files. A concurrent removal or provider
                // change must invalidate this candidate before it reaches the BT session.
                var snapshot = scan == null ? null : root.scanSeeds(scan);
                synchronized (engine) {
                    if (snapshot != null) {
                        if (!engine.seeding || engine.rescan || !scan.equals(engine.settings)) {
                            release(snapshot);
                            nextScan = now;
                            continue;
                        }
                        if (inventory != null) release(inventory);
                        inventory = snapshot;
                        engine.issues = (List<?>)snapshot.get("issues");
                        nextScan = now + TimeUnit.SECONDS.toNanos(30);
                        nextReconcile = now;
                    }
                    if (engine.seeding && inventory != null && !engine.rescan && now >= nextReconcile) {
                        if (manual && !((Map<?,?>)state.get("errors")).isEmpty())
                            throw new IOException("Native provider reported a storage or transfer failure");
                        Map<String,Object> reconciliation = ((Map<String,Object>) seedInventory.reconcileInventory(root.readDatabaseArgs(Map.of(
                                "root",root.cachedPath(),"session",engine.session(),"snapshot",inventory.get("snapshot"),
                                "verifying",List.of(),"authorized",engine.ids(),"blocked",List.of(),"automatic",!manual))));
                        Map<String,Object> observed = ((Map<String,Object>) seedInventory.inventoryState(root.readDatabaseArgs(Map.of(
                                "root",root.cachedPath(),"session",engine.session(),"snapshot",inventory.get("snapshot"),
                                "enabled",true,"state",Map.of(),"issues",engine.issues))));
                        engine.provision = (Map<String,Object>)observed.get("provision");
                        engine.publishSharing();
                        if (!((Map<?,?>)reconciliation.get("issues")).isEmpty())
                            throw new IOException("Could not load verified seed inventory");
                        if (reported && !Boolean.TRUE.equals(reconciliation.get("pending")))
                            nextReconcile = now + TimeUnit.SECONDS.toNanos(2);
                        if (!reported) {
                            if (!Boolean.TRUE.equals(state.get("listening")) || ((Number)state.get("listen_port")).intValue() < 1) {
                                if (now-started > TimeUnit.SECONDS.toNanos(10))
                                    throw new IOException("Cannot bind native BT listener");
                            } else if (!Boolean.TRUE.equals(reconciliation.get("pending"))) {
                                output.println(json.writeValueAsString(Map.of("listen_port",state.get("listen_port"),
                                        "eligible",inventory.get("eligible"),"excluded",((List<?>)inventory.get("issues")).size())));
                                output.flush();
                                reported = true;
                            }
                        }
                    } else if (!engine.seeding && inventory != null) {
                        release(inventory);
                        inventory = null;
                    } else if (!engine.seeding && !reported) {
                        output.println(json.writeValueAsString(Map.of("status","running","auto_seed",false)));
                        output.flush();
                        reported = true;
                    }
                }
                if (stop.await(200,TimeUnit.MILLISECONDS)) return;
            }
        } finally {
            if (inventory != null) release(inventory);
        }
    }

    private void release(Map<String,Object> inventory) {
        seedInventory.releaseInventory(Map.of("snapshot",inventory.get("snapshot")));
    }
}
