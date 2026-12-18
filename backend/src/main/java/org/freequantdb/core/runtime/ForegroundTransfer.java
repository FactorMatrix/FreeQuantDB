package org.freequantdb.core.runtime;

import org.freequantdb.core.runtime.LocalRuntime.Root;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;

/** Finite native transfer for a JVM without a resident owner. Never accepts inbound HTTP. */
@Service
@SuppressWarnings("unchecked")
public final class ForegroundTransfer {
    private final LocalRuntime runtime;

    public ForegroundTransfer(LocalRuntime runtime) { this.runtime = runtime; }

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

    /** One root lock, scheduler and native queue per process. No arbitrary task is resumed on startup. */
    final class Engine implements AutoCloseable {
        private final Root root;
        final Map<String,Object> settings;
        final String scheduler = UUID.randomUUID().toString();
        private final Map<String,Object> preparations = new HashMap<>();
        private final Map<String,Double> starts = new HashMap<>();
        private final Map<String,Object> queue = new HashMap<>();
        private final List<?> peers;
        private final Set<String> pending = new LinkedHashSet<>();
        private long connect;
        private String session;

        Engine(Root root) {
            this.root = root;
            settings = root.settings();
            peers = ((List<Map<String,Object>>)settings.get("peer_nodes")).stream()
                    .filter(p -> Boolean.TRUE.equals(p.get("enabled")))
                    .map(p -> Map.of("host",p.get("ip"),"port",p.get("port"))).toList();
            queue.put("scheduler",scheduler);
            queue.put("owner",scheduler);
            queue.put("preparations",preparations);
            for (String key : List.of("max_active","max_retries","retry_interval")) queue.put(key,settings.get(key));
            root.storage("jobs.scheduler_open",Map.of("root",root.path(),"callback",scheduler,"standalone",true));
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
                if (org.freequantdb.core.management.DownloadManagement.needsAuthorization(task.get("status"))) continue;
                var id = (String)task.get("id");
                pending.remove(id);
                starts.remove(id);
                preparations.remove(id);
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
            double clock = now / 1e9;
            Map<String,Object> state = runtime.call("bt.session.poll",Map.of("session",session(),"include_downloads",false));
            if (ids.isEmpty()) return state;
            queue.put("timestamp",System.currentTimeMillis()/1000.0);
            Map<String,Object> page = root.storage("downloads.run_queue",queue);
            if (Boolean.TRUE.equals(page.get("need_authorization"))) {
                queue.put("ids",ids);
                return state;
            }
            queue.remove("ids");
            for (var change : (List<Map<String,Object>>)page.get("changes")) {
                var id = (String)change.get("id");
                switch ((String)change.get("action")) {
                    case "preparing" -> preparations.put(id,change.get("preparation"));
                    case "start", "reuse" -> {
                        preparations.remove(id);
                        starts.put(id,clock);
                    }
                    case "failed" -> preparations.remove(id);
                }
            }
            for (var error : ((Map<String,String>)state.get("errors")).entrySet())
                if (pending.contains(error.getKey())) fail(root,queue,error.getKey(),error.getValue(),false);
            Map<String,Object> progress = root.storage("downloads.observe_session", Map.of(
                    "session",session,"authorized",ids,"started",starts,"clock",clock,
                    "verifying",List.of(),"peer_timeout",settings.get("peer_timeout")));
            for (String id : (List<String>)progress.get("advanced")) starts.put(id,clock);
            for (var failure : (List<Map<String,Object>>)progress.get("failures"))
                fail(root,queue,(String)failure.get("id"),(String)failure.get("reason"),Boolean.TRUE.equals(failure.get("retry")));
            for (var completed : (List<Map<String,Object>>)progress.get("completed")) {
                String id = (String)completed.get("id");
                try {
                    root.finish(session,id,settings);
                } catch (IllegalArgumentException error) {
                    fail(root,queue,id,"validation_or_storage_failed: " + error.getMessage(),false);
                }
            }
            if (now >= connect && !peers.isEmpty()) {
                runtime.call("bt.session.connect",Map.of("session",session,"peers",peers));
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
