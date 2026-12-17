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
            var settings = root.settings();
            var request = new HashMap<>(options);
            request.put("require_complete",strict);
            var result = runtime.await("sdk.transfer_plan",request);
            if (result.containsKey("refresh")) {
                root.refresh(result.get("refresh"));
                request.put("refreshed",true);
                result = runtime.await("sdk.transfer_plan",request);
            }
            List<String> ids = root.storage("storage.task_packages", Map.of("root",root.path(),"items",result.remove("items")));
            result.put("task_ids",ids);
            if (ids.isEmpty()) return result;
            root.storage("storage.task_resume",Map.of("ids",ids,"transition",runtime.<Object>call("downloads.resume",Map.of())));
            String session = root.openSession(settings);
            try {
                String scheduler = UUID.randomUUID().toString();
                root.storage("jobs.scheduler_open",Map.of("root",root.path(),"callback",scheduler,"standalone",true));
                try {
                    run(root,ids,session,scheduler,settings,timeout,result);
                } finally {
                    root.storage("storage.task_queue_release",Map.of("owner",scheduler));
                    Map<String,Object> state;
                    do {
                        state = root.storage("jobs.scheduler_close",Map.of("scheduler",scheduler));
                        if (!Boolean.TRUE.equals(state.get("closed"))) Thread.sleep(50);
                    } while (!Boolean.TRUE.equals(state.get("closed")));
                }
            } finally {
                runtime.call("bt.session.close",Map.of("session",session));
            }
            return result;
        }
    }

    private void run(Root root, List<String> ids, String session, String scheduler, Map<String,Object> settings,
                     Number timeout, Map<String,Object> result) throws InterruptedException {
        var peers = ((List<Map<String,Object>>)settings.get("peer_nodes")).stream()
                .filter(p -> Boolean.TRUE.equals(p.get("enabled")))
                .map(p -> Map.of("host",p.get("ip"),"port",p.get("port"))).toList();
        var preparations = new HashMap<String,Object>();
        var starts = new HashMap<String,Double>();
        var queue = new HashMap<String,Object>();
        queue.put("session",session);
        queue.put("scheduler",scheduler);
        queue.put("owner",scheduler);
        queue.put("preparations",preparations);
        queue.put("ids",ids);
        for (String key : List.of("max_active","max_retries","retry_interval")) queue.put(key,settings.get(key));
        long start = System.nanoTime(), connect = start;
        while (timeout == null || System.nanoTime() - start < timeout.doubleValue() * 1e9) {
            root.path();
            long now = System.nanoTime();
            double clock = now / 1e9;
            Map<String,Object> state = runtime.call("bt.session.poll",Map.of("session",session,"include_downloads",false));
            queue.put("timestamp",System.currentTimeMillis()/1000.0);
            Map<String,Object> page = root.storage("downloads.run_queue",queue);
            if (Boolean.TRUE.equals(page.get("need_authorization"))) {
                queue.put("ids",ids);
                continue;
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
                fail(root,queue,error.getKey(),error.getValue(),false);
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
            List<Map<String,Object>> tasks = root.storage("storage.task_by_ids",Map.of("ids",ids));
            String status = runtime.call("downloads.wait", Map.of("statuses",
                    tasks.stream().map(row -> row.get("status")).distinct().toList()));
            if (!status.equals("waiting")) {
                result.put("status",status);
                result.put("tasks",tasks);
                return;
            }
            if (now >= connect && !peers.isEmpty()) {
                runtime.call("bt.session.connect",Map.of("session",session,"peers",peers));
                connect = now + 1_000_000_000L;
            }
            Thread.sleep(200);
        }
        result.put("status","timeout");
    }

    private static void fail(Root root, Map<String,Object> queue, String id, String reason, boolean retry) {
        var args = new HashMap<>(queue);
        args.put("id",id);
        args.put("reason",reason);
        args.put("retry",retry);
        root.storage("downloads.fail_attempt",args);
    }
}
