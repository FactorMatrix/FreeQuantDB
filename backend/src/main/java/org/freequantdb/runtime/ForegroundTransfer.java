package org.freequantdb.runtime;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.modules.workbench.service.CalendarCatalog;
import org.freequantdb.modules.catalog.service.CatalogSources;
import org.freequantdb.modules.download.service.DownloadManagement;
import org.freequantdb.modules.jobs.JobContext;
import org.freequantdb.modules.jobs.JobHandler;
import org.freequantdb.modules.jobs.JobScheduler;
import org.freequantdb.modules.planning.service.PackagePlans;
import org.freequantdb.modules.planning.service.OverviewSnapshot;
import org.freequantdb.infrastructure.network.PeerPolicy;
import org.freequantdb.modules.seeding.service.SeedInventory;
import org.freequantdb.modules.storage.service.LocalPackageAdoption;
import org.freequantdb.modules.subscription.service.SubscriptionOwner;
import org.freequantdb.modules.download.api.DownloadTaskApi;
import org.freequantdb.infrastructure.torrent.TorrentSessions;
import org.freequantdb.modules.transfer.service.TransferWorker;

import org.freequantdb.modules.transfer.dto.ProviderRequest;
import org.freequantdb.modules.download.dto.TaskCommand;
import org.freequantdb.modules.transfer.service.SeedingManagement;

import org.freequantdb.runtime.LocalRuntime.Root;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;

/** Finite native transfer for a JVM without a resident owner. Never accepts inbound HTTP. */
@Service
@SuppressWarnings("unchecked")
public final class ForegroundTransfer {
    private final AsyncOperations asyncOperations;
    private final DownloadManagement downloadManagement;
    private final JobScheduler jobScheduler;
    private final CatalogSources sources;
    private final CalendarCatalog calendars;
    private final OverviewSnapshot overviews;
    private final PackagePlans packagePlans;
    private final PeerPolicy peerPolicy;
    private final SeedInventory seedInventory;
    private final LocalPackageAdoption localPackageAdoption;
    private final SubscriptionOwner subscriptionOwner;
    private final DownloadTaskApi taskStorage;
    private final TorrentSessions torrentSessions;
    private final TransferWorker transferWorker;

    private final SeedingManagement seedingPolicy;

    public ForegroundTransfer(SeedingManagement seedingPolicy,
            AsyncOperations asyncOperations,
            DownloadManagement downloadManagement,
            JobScheduler jobScheduler, CatalogSources sources, CalendarCatalog calendars, OverviewSnapshot overviews,
            PackagePlans packagePlans,
            PeerPolicy peerPolicy,
            SeedInventory seedInventory,
            LocalPackageAdoption localPackageAdoption,
            SubscriptionOwner subscriptionOwner,
            DownloadTaskApi taskStorage,
            TorrentSessions torrentSessions,
            TransferWorker transferWorker) {
        this.asyncOperations = asyncOperations;
        this.downloadManagement = downloadManagement;
        this.jobScheduler = jobScheduler;
        this.sources = sources;
        this.calendars = calendars;
        this.overviews = overviews;
        this.packagePlans = packagePlans;
        this.peerPolicy = peerPolicy;
        this.seedInventory = seedInventory;
        this.localPackageAdoption = localPackageAdoption;
        this.subscriptionOwner = subscriptionOwner;
        this.taskStorage = taskStorage;
        this.torrentSessions = torrentSessions;
        this.transferWorker = transferWorker;
        this.seedingPolicy = seedingPolicy;
    }

    public Map<String,Object> download(Root root, Map<String,Object> options, boolean strict, Number timeout)
            throws IOException, InterruptedException {
        try (var lock = root.lock()) {
            var body = new HashMap<String,Object>();
            body.put("scope", options.get("scope"));
            body.put("start", options.get("start_date"));
            body.put("end", options.get("end_date"));
            body.put("require_complete", strict);
            var result = new LinkedHashMap<>((Map<String,Object>)asyncOperations.await(packagePlans.sdkEnqueue(Map.of(
                    "root",root.path(),"default_source",root.defaultSource(),"body",body))).get("value"));
            var ids = (List<String>)result.get("task_ids");
            return execute(root,result,ids,timeout);
        }
    }

    public Object subscribe(Root root, Map<String,Object> body) throws IOException, InterruptedException {
        try (var lock = root.lock(); var engine = new Engine(root)) {
            return engine.subscriptions.subscribe(body, root.primary());
        }
    }

    public Map<String,Object> packages(Root root, Map<String,Object> body, Number timeout)
            throws IOException, InterruptedException {
        try (var lock = root.lock()) {
            var result = new LinkedHashMap<>((Map<String,Object>)asyncOperations.await(packagePlans.catalogEnqueue(Map.of(
                    "root",root.path(),"primary",root.primary(),"body",body,"authorized",List.of()))).get("value"));
            return execute(root,result,(List<String>)result.get("task_ids"),timeout);
        }
    }

    private Map<String,Object> execute(Root root, Map<String,Object> result, List<String> ids, Number timeout)
            throws InterruptedException {
        if (ids.isEmpty()) return result;
        try (var engine = new Engine(root)) {
            engine.authorize(ids,true);
            long start = System.nanoTime();
            while (timeout == null || System.nanoTime() - start < timeout.doubleValue() * 1e9) {
                engine.tick();
                var tasks = engine.states();
                String status = ((String) downloadManagement.downloadsWait(Map.of("statuses",
                        tasks.stream().map(row -> row.get("status")).distinct().toList())));
                if (!status.equals("waiting")) {
                    result.put("status",status);
                    result.put("tasks",tasks);
                    return result;
                }
                Thread.sleep(200);
            }
        }
        result.put("status","timeout");
        return result;
    }

    /** A single native queue and scheduler for the locked root. */
    final class Engine implements AutoCloseable {
        private final Root root;
        final Map<String,Object> settings;
        final SubscriptionOwner.Session subscriptions;
        final String scheduler = UUID.randomUUID().toString();
        private final Map<String,Object> queue = new HashMap<>();
        private List<?> peers;
        boolean seeding;
        ResidentNetwork network;
        Long providerParent;
        boolean rescan;
        Map<String,Object> provision = Map.of("status","stopped","issues",List.of());
        List<?> issues = List.of();
        private final Set<String> pending = new LinkedHashSet<>();
        private long connect;
        private volatile String session;
        private volatile List<String> authorized = List.of();
        // Read-only workbench requests must not wait for file verification or a queue commit.
        // The owner serializes mutations and publishes only immutable snapshots to readers.
        record Sharing(boolean enabled, Long parent, Map<String,Object> provision, List<?> issues) {}
        private volatile Sharing sharing = new Sharing(false, null, provision, issues);
        final Object binding = new Object();

        Sharing sharing() { return sharing; }

        void publishSharing() {
            sharing = new Sharing(seeding, providerParent, provision, List.copyOf(issues));
        }

        private void publishQueue() {
            authorized = List.copyOf(pending);
            queue.put("ids",authorized);
        }

        Engine(Root root) {
            this.root = root;
            settings = new HashMap<>(root.settings());
            refreshNodes();
            queue.put("scheduler",scheduler);
            queue.put("owner",scheduler);
            for (String key : List.of("max_active","max_retries","retry_interval")) queue.put(key,settings.get(key));
            subscriptions = subscriptionOwner.open(root.workerRoot(), scheduler, this::activeSession);
            JobHandler subscriptionHandler = new JobHandler() {
                @Override public String kind() { return JobScheduler.Kind.subscription_check.name(); }
                @Override public Object execute(JobContext context, Map<String, Object> payload) {
                    return subscriptions.runScheduled(context.jobId(), payload);
                }
            };
            jobScheduler.open(scheduler, root.database(), root.workerRoot(),
                    Map.of(subscriptionHandler.kind(), subscriptionHandler), this::inventoryChanged);
        }

        void inventoryChanged() {
            calendars.invalidate();
            overviews.invalidate(scheduler);
        }

        void overlayPeers(List<Map<String,Object>> peers) {
            settings.putAll(root.updateSettings(Map.of("peer_nodes",peers)));
            refreshNodes();
        }

        void refreshNodes() {
            peers = ((List<Map<String,Object>>)settings.get("peer_nodes")).stream()
                    .filter(p -> Boolean.TRUE.equals(p.get("enabled")))
                    .map(p -> Map.of("host",p.get("ip"),"port",p.get("port"))).toList();
        }

        synchronized Object peer(boolean node, ResidentWorkbench.PeerChange change, Map<String,Object> body) {
            if (change != ResidentWorkbench.PeerChange.LIST) {
                String action = change.name().toLowerCase(java.util.Locale.ROOT);
                var item = new HashMap<>(body);
                if (action.equals("set")) {
                    item.putIfAbsent("enabled",true);
                    if (node) item.putIfAbsent("note","");
                }
                settings.putAll(root.changePeer(node ? "nodes" : "priority",action,item));
                refreshNodes();
            }
            if (node) return Map.of("nodes",settings.get("peer_nodes"));
            if (session != null) return (change == ResidentWorkbench.PeerChange.LIST ? torrentSessions.sessionPriorityView(Map.of("session",session,"priority_rules",settings.get("priority_rules"))) : torrentSessions.sessionPrioritySet(Map.of("session",session,"priority_rules",settings.get("priority_rules"))));
            return peerPolicy.priorityView(Map.of("active",false,"rules",settings.get("priority_rules"),
                    "global_upload_limit",settings.get("upload_limit")));
        }

        record ProviderResult(boolean enabled, Map<String,Object> provision) {}

        synchronized ProviderResult stopProvider(Long parentPid) {
            if (parentPid != null && !Objects.equals(providerParent,parentPid))
                throw new IllegalArgumentException("Another foreground process owns this provider");
            if (parentPid == null) settings.putAll(root.updateSettings(Map.of("auto_seed",false,"provider",false)));
            seeding = false;
            providerParent = null;
            if (session != null) seedInventory.reconcileInventory(root.databaseArgs(Map.of(
                    "root",root.path(),"session",session,"verifying",List.of(),"authorized",ids(),
                    "blocked",List.of(),"automatic",false)));
            // Pausing drops live transfers, but does not invalidate the last verified inventory.
            var stopped = new LinkedHashMap<String,Object>();
            stopped.put("status", "stopped");
            stopped.put("message", "本次做种已结束。");
            stopped.put("issues", List.of());
            if (provision.get("eligible") instanceof Number count) stopped.put("eligible", count);
            provision = Map.copyOf(stopped);
            publishSharing();
            return new ProviderResult(false,provision);
        }

        synchronized ProviderResult startProvider(ProviderRequest request) {
            var changes = seedingPolicy.settingsFor(request,settings);
            var next = new LinkedHashMap<>(settings);
            next.putAll(changes);
            var rejected = new ArrayList<Map<String, Object>>();
            if (!request.auto()) {
                try {
                    for (var failure : localPackageAdoption.adoptAll(root.workerRoot().checked(),
                            entry -> SeedingManagement.selected(entry, next)).failures()) {
                        var issue = new LinkedHashMap<String, Object>();
                        issue.put("path", failure.descriptorPath());
                        issue.put("scope", failure.scope());
                        issue.put("reason", failure.reason());
                        if (failure.detail() != null) issue.put("detail", failure.detail());
                        rejected.add(issue);
                    }
                } catch (IOException error) {
                    throw new java.io.UncheckedIOException(error);
                }
            }
            var candidate = root.scanSeeds(next);
            try {
                int eligible = ((Number) candidate.get("eligible")).intValue();
                var problems = new ArrayList<Object>((List<?>)candidate.get("issues"));
                problems.addAll(rejected);
                var initial = new LinkedHashMap<String,Object>();
                initial.put("checked",eligible + problems.size());
                initial.put("prepared",eligible);
                Map<String,Object> observed = ((Map<String,Object>) seedInventory.inventoryState(root.databaseArgs(Map.of(
                        "root",root.path(),"snapshot",candidate.get("snapshot"),"enabled",true,
                        "state",initial,"issues",problems))));
                var attempt = (Map<String,Object>)observed.get("provision");
                if (eligible == 0 && !request.auto()) return new ProviderResult(false,attempt);
                updateConfiguration(changes);
                String active = session();
                torrentSessions.uploadPolicy(active, ((Number) settings.get("upload_limit")).intValue());
                providerParent = request.parentPid();
                seeding = true;
                rescan = true;
                provision = attempt;
                issues = problems;
                publishSharing();
                return new ProviderResult(true,provision);
            } finally {
                seedInventory.releaseInventory(Map.of("snapshot",candidate.get("snapshot")));
            }
        }

        String activeSession() { return session; }
        Integer activeSharingPort() { return session == null ? null : torrentSessions.seedingPort(session); }

        synchronized Object control(TaskCommand command) {
            for (String id : command.ids())
                if (taskStorage.taskGet(root.databaseArgs(Map.of("id",id))) == null)
                    throw new IllegalArgumentException("Unknown task");
            var tasks = new ArrayList<Object>();
            try {
                for (String id : command.ids()) {
                    var result = transferWorker.control(root.database(), session, id, command.operation(), pending.contains(id));
                    if (result.authorize()) pending.add(id);
                    else pending.remove(id);
                    tasks.add(result.task());
                }
            } finally { publishQueue(); }
            return tasks.size() == 1 ? tasks.get(0) : Map.of("tasks",tasks,"task_ids",command.ids());
        }

        private void updateConfiguration(Map<String,Object> changes) {
            boolean rebind = List.of("listen","discovery").stream()
                    .anyMatch(key -> changes.containsKey(key) && !Objects.equals(changes.get(key),settings.get(key)));
            if (rebind && (settings.containsKey("overlay") || "1".equals(System.getenv("FQDB_CONTAINER"))))
                throw new IllegalArgumentException("Listener is managed by the deployment");
            if (rebind && session != null && (!pending.isEmpty() || providerParent != null ||
                    seeding && !"no_data".equals(provision.get("status"))))
                throw new IllegalArgumentException("Stop active BitTorrent work before changing listen or discovery");
            settings.putAll(root.updateSettings(changes));
            if (rebind && session != null) synchronized (binding) {
                torrentSessions.close(session);
                session = null;
                queue.remove("session");
                if (seeding) session();
            }
        }

        synchronized Object configure(Map<String,Object> changes) {
            if (!Set.of("upload_limit","download_limit","connections_limit","peer_timeout","retry_interval",
                    "max_active","max_retries","hot_set_size","network_profile","listen","discovery",
                    "execution_mode","ssh_host","ssh_port","ssh_user","ssh_key_path","ssh_use_agent",
                    "remote_root","worker_path","worker_java_path","io_concurrency",
                    "upgrade_channel","auto_upgrade").containsAll(changes.keySet()))
                throw new IllegalArgumentException("Unsupported live setting");
            updateConfiguration(changes);
            for (String key : List.of("max_active","max_retries","retry_interval")) queue.put(key,settings.get(key));
            if (session != null) {
                torrentSessions.uploadPolicy(session, ((Number) settings.get("upload_limit")).intValue());
                torrentSessions.btSessionApply(Map.of("session",session,"settings",Map.of(
                        "download_rate_limit",settings.get("download_limit"),"connections_limit",settings.get("connections_limit"),
                        "network_profile",settings.get("network_profile"))));
            }
            var visible = new LinkedHashMap<>(settings);
            visible.remove("source_adapters");
            return visible;
        }

        String session() {
            if (session == null) {
                session = root.openSession(settings);
                queue.put("session",session);
            }
            return session;
        }

        List<String> ids() { return authorized; }

        void authorize(List<String> selected, boolean resume) {
            var fresh = selected.stream().filter(id -> !pending.contains(id)).distinct().toList();
            if (fresh.isEmpty()) return;
            if (resume) taskStorage.resume(root.database(), fresh, downloadManagement.resumeTransition());
            pending.addAll(fresh);
            publishQueue();
        }

        List<Map<String,Object>> states() {
            return ((List<Map<String,Object>>) taskStorage.taskByIds(root.databaseArgs(Map.of("ids",ids()))));
        }

        boolean retireCompleted() {
            if (pending.isEmpty()) return false;
            boolean changed = false;
            for (var task : states()) {
                if (org.freequantdb.modules.download.service.DownloadManagement.needsAuthorization(task.get("status"))) continue;
                var id = (String)task.get("id");
                pending.remove(id);
                changed = true;
            }
            if (changed) {
                publishQueue();
                inventoryChanged();
            }
            return changed;
        }

        Map<String,Object> tick() {
            root.cachedPath();
            var ids = ids();
            if (session == null && ids.isEmpty()) return Map.of();
            long now = System.nanoTime();
            Map<String,Object> state = torrentSessions.poll(session(), false);
            if (ids.isEmpty()) return state;
            queue.put("timestamp",System.currentTimeMillis()/1000.0);
            Map<String,Object> page = ((Map<String,Object>) transferWorker.downloadsRunQueue(root.databaseArgs(queue)));
            if (Boolean.TRUE.equals(page.get("need_authorization"))) {
                queue.put("ids",ids);
                return state;
            }
            queue.remove("ids");
            for (var error : ((Map<String,String>)state.get("errors")).entrySet())
                if (pending.contains(error.getKey())) fail(root,queue,error.getKey(),error.getValue(),false);
            root.advance(session,ids,settings,seeding);
            if (now >= connect) {
                var targets = new ArrayList<Object>(peers);
                if (network != null) for (var peer : network.endpoints())
                    targets.add(Map.of("host",peer.get(0),"port",peer.get(1)));
                if (!targets.isEmpty())
                    torrentSessions.btSessionConnect(Map.of("session",session,"peers",targets));
                connect = now + 1_000_000_000L;
            }
            return state;
        }

        @Override public void close() throws InterruptedException {
            try {
                subscriptions.close();
                taskStorage.taskQueueRelease(root.databaseArgs(Map.of("owner",scheduler)));
                while (!jobScheduler.close(scheduler)) {
                    Thread.sleep(50);
                }
            } finally {
                overviews.release(scheduler);
                if (session != null) torrentSessions.close(session);
            }
        }
    }

    private void fail(Root root, Map<String,Object> queue, String id, String reason, boolean retry) {
        var args = new HashMap<>(queue);
        args.put("id",id);
        args.put("reason",reason);
        args.put("retry",retry);
        transferWorker.downloadsFailAttempt(root.databaseArgs(args));
    }
}
