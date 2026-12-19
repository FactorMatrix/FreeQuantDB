package org.freequantdb.runtime;

import org.freequantdb.modules.seeding.dto.ProviderRequest;
import org.freequantdb.modules.download.dto.TaskCommand;
import org.freequantdb.modules.seeding.service.SeedingManagement;

import org.freequantdb.runtime.LocalRuntime.Root;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;

/** Finite native transfer for a JVM without a resident owner. Never accepts inbound HTTP. */
@Service
@SuppressWarnings("unchecked")
public final class ForegroundTransfer {
    private final LocalRuntime runtime;

    private final SeedingManagement seedingPolicy;

    public ForegroundTransfer(LocalRuntime runtime, SeedingManagement seedingPolicy) {
        this.runtime = runtime;
        this.seedingPolicy = seedingPolicy;
    }

    public Map<String,Object> download(Root root, Map<String,Object> options, boolean strict, Number timeout)
            throws IOException, InterruptedException {
        try (var lock = root.lock()) {
            var body = new HashMap<String,Object>();
            body.put("dataset",options.get("dataset"));
            body.put("frequency",options.get("frequency"));
            body.put("start",options.get("start_date"));
            body.put("end",options.get("end_date"));
            body.put("require_complete",strict);
            var result = new LinkedHashMap<>((Map<String,Object>)runtime.await("sdk.enqueue",Map.of(
                    "root",root.path(),"default_source",root.defaultSource(),"body",body)).get("value"));
            var ids = (List<String>)result.get("task_ids");
            return execute(root,result,ids,timeout);
        }
    }

    public Object subscribe(Root root, Map<String,Object> body) throws IOException, InterruptedException {
        try (var lock = root.lock(); var engine = new Engine(root)) {
            var request = Map.<String,Object>of("root",root.path(),"scheduler",engine.scheduler,
                    "primary",root.primary(),"body",body);
            try { return runtime.<Map<String,Object>>call("subscriptions.owner_subscribe",request).get("result"); }
            finally { runtime.call("subscriptions.owner_close",request); }
        }
    }

    public Map<String,Object> packages(Root root, Map<String,Object> body, Number timeout)
            throws IOException, InterruptedException {
        try (var lock = root.lock()) {
            var result = new LinkedHashMap<>((Map<String,Object>)runtime.await("catalog.enqueue",Map.of(
                    "root",root.path(),"primary",root.primary(),"body",body,"authorized",List.of())).get("value"));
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
                String status = runtime.call("downloads.wait", Map.of("statuses",
                        tasks.stream().map(row -> row.get("status")).distinct().toList()));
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
        final String scheduler = UUID.randomUUID().toString();
        private final Map<String,Object> queue = new HashMap<>();
        private List<?> peers;
        boolean seeding;
        ResidentNetwork network;
        Long providerParent;
        boolean rescan;
        Map<String,Object> provision = Map.of("status","stopped");
        List<?> issues = List.of();
        private final Set<String> pending = new LinkedHashSet<>();
        private long connect;
        private String session;

        Engine(Root root) {
            this.root = root;
            settings = new HashMap<>(root.settings());
            refreshNodes();
            queue.put("scheduler",scheduler);
            queue.put("owner",scheduler);
            for (String key : List.of("max_active","max_retries","retry_interval")) queue.put(key,settings.get(key));
            root.storage("jobs.scheduler_open",Map.of("root",root.path(),"callback",scheduler));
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

        synchronized Object peer(String op, Map<String,Object> body) {
            boolean node = op.startsWith("peers_");
            if (!op.endsWith("_list")) {
                String action = op.endsWith("_remove") ? "remove" : op.endsWith("_enable") ? "enable" : "set";
                var item = new HashMap<>(body);
                if (action.equals("set")) {
                    item.putIfAbsent("enabled",true);
                    if (node) item.putIfAbsent("note","");
                }
                settings.putAll(root.changePeer(node ? "nodes" : "priority",action,item));
                refreshNodes();
            }
            if (node) return Map.of("nodes",settings.get("peer_nodes"));
            if (session != null) return runtime.call(op.endsWith("_list") ? "bt.session.priority_view" : "bt.session.priority_set",
                    Map.of("session",session,"priority_rules",settings.get("priority_rules")));
            return runtime.call("peers.priority_view",Map.of("active",false,"rules",settings.get("priority_rules"),
                    "global_upload_limit",settings.get("upload_limit")));
        }

        record ProviderResult(boolean enabled, Map<String,Object> provision) {}

        synchronized ProviderResult stopProvider(Long parentPid) {
            if (parentPid != null && !Objects.equals(providerParent,parentPid))
                throw new IllegalArgumentException("Another foreground process owns this provider");
            if (parentPid == null) settings.putAll(root.updateSettings(Map.of("auto_seed",false,"provider",false)));
            seeding = false;
            providerParent = null;
            if (session != null) root.storage("seeding.reconcile_inventory", Map.of(
                    "root",root.path(),"session",session,"verifying",List.of(),"authorized",ids(),
                    "blocked",List.of(),"automatic",false));
            provision = Map.of("status","stopped","message","本次做种已结束。");
            issues = List.of();
            return new ProviderResult(false,provision);
        }

        synchronized ProviderResult startProvider(ProviderRequest request) {
            var changes = seedingPolicy.settingsFor(request,settings);
            var next = new LinkedHashMap<>(settings);
            next.putAll(changes);
            var candidate = root.scanSeeds(next);
            try {
                int eligible = ((Number) candidate.get("eligible")).intValue();
                var problems = (List<?>)candidate.get("issues");
                var initial = new LinkedHashMap<String,Object>();
                initial.put("checked",eligible + problems.size());
                initial.put("prepared",eligible);
                Map<String,Object> observed = root.storage("seeding.inventory_state", Map.of(
                        "root",root.path(),"snapshot",candidate.get("snapshot"),"enabled",true,
                        "state",initial,"issues",problems));
                var attempt = (Map<String,Object>)observed.get("provision");
                if (eligible == 0 && !request.auto()) return new ProviderResult(false,attempt);
                updateConfiguration(changes);
                String active = session();
                runtime.call("bt.session.upload_policy",Map.of("session",active,"seed_limit",settings.get("upload_limit")));
                providerParent = request.parentPid();
                seeding = true;
                rescan = true;
                provision = attempt;
                issues = problems;
                return new ProviderResult(true,provision);
            } finally {
                runtime.call("seeding.release_inventory",Map.of("snapshot",candidate.get("snapshot")));
            }
        }

        String activeSession() { return session; }

        synchronized Object control(TaskCommand command) {
            for (String id : command.ids())
                if (root.storage("storage.task_get", Map.of("id",id)) == null)
                    throw new IllegalArgumentException("Unknown task");
            var tasks = new ArrayList<Object>();
            for (String id : command.ids()) {
                var request = new HashMap<String,Object>();
                request.put("id",id);
                request.put("session",session);
                request.put("authorized",pending.contains(id));
                request.put("operation",command.operation().name());
                Map<String,Object> result = root.storage("downloads.control_attempt",request);
                if (Boolean.TRUE.equals(result.get("authorize"))) pending.add(id);
                else pending.remove(id);
                tasks.add(result.get("task"));
            }
            queue.put("ids",ids());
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
            if (rebind && session != null) {
                runtime.call("bt.session.close",Map.of("session",session));
                session = null;
                queue.remove("session");
                if (seeding) session();
            }
        }

        synchronized Object configure(Map<String,Object> changes) {
            if (!Set.of("upload_limit","download_limit","connections_limit","peer_timeout","retry_interval",
                    "max_active","max_retries","hot_set_size","legacy_rotation","network_profile","listen","discovery").containsAll(changes.keySet()))
                throw new IllegalArgumentException("Unsupported live setting");
            updateConfiguration(changes);
            for (String key : List.of("max_active","max_retries","retry_interval")) queue.put(key,settings.get(key));
            if (session != null) {
                runtime.call("bt.session.upload_policy",Map.of("session",session,"seed_limit",settings.get("upload_limit")));
                runtime.call("bt.session.apply",Map.of("session",session,"settings",Map.of(
                        "download_rate_limit",settings.get("download_limit"),"connections_limit",settings.get("connections_limit"),
                        "network_profile",settings.get("network_profile"))));
            }
            return new LinkedHashMap<>(settings);
        }

        String session() {
            if (session == null) {
                session = root.openSession(settings);
                queue.put("session",session);
            }
            return session;
        }

        List<String> ids() { return List.copyOf(pending); }

        void authorize(List<String> selected, boolean resume) {
            var fresh = selected.stream().filter(id -> !pending.contains(id)).distinct().toList();
            if (fresh.isEmpty()) return;
            if (resume) root.storage("storage.task_resume",Map.of("ids",fresh,
                    "transition",runtime.<Object>call("downloads.resume",Map.of())));
            pending.addAll(fresh);
            queue.put("ids",ids());
        }

        List<Map<String,Object>> states() {
            return root.storage("storage.task_by_ids",Map.of("ids",ids()));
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
            if (changed) queue.put("ids",ids());
            return changed;
        }

        Map<String,Object> tick() {
            root.path();
            var ids = ids();
            if (session == null && ids.isEmpty()) return Map.of();
            long now = System.nanoTime();
            Map<String,Object> state = runtime.call("bt.session.poll",Map.of("session",session(),"include_downloads",false));
            if (ids.isEmpty()) return state;
            queue.put("timestamp",System.currentTimeMillis()/1000.0);
            Map<String,Object> page = root.storage("downloads.run_queue",queue);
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
                    runtime.call("bt.session.connect",Map.of("session",session,"peers",targets));
                connect = now + 1_000_000_000L;
            }
            return state;
        }

        @Override public void close() throws InterruptedException {
            try {
                root.storage("storage.task_queue_release",Map.of("owner",scheduler));
                while (true) {
                    Map<String,Object> state = root.storage("jobs.scheduler_close",Map.of("scheduler",scheduler));
                    if (Boolean.TRUE.equals(state.get("closed"))) break;
                    Thread.sleep(50);
                }
            } finally {
                if (session != null) runtime.call("bt.session.close",Map.of("session",session));
            }
        }
    }

    private static void fail(Root root, Map<String,Object> queue, String id, String reason, boolean retry) {
        var args = new HashMap<>(queue);
        args.put("id",id);
        args.put("reason",reason);
        args.put("retry",retry);
        root.storage("downloads.fail_attempt",args);
    }
}
