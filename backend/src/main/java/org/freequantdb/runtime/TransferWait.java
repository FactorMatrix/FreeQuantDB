package org.freequantdb.core.runtime;

import jakarta.annotation.PreDestroy;
import org.freequantdb.core.jobs.AsyncOperations;
import org.freequantdb.core.management.ManagementDomain;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.net.ConnectException;
import java.util.*;
import java.util.concurrent.*;

/** Observe only the requested identities. Waiting never starts or reauthorizes a transfer. */
@Service
@SuppressWarnings("unchecked")
public final class TransferWait implements ManagementDomain {
    private final ObjectProvider<LocalRuntime> runtime;
    private final AsyncOperations jobs;
    private final ExecutorService waits = Executors.newFixedThreadPool(8);

    public TransferWait(ObjectProvider<LocalRuntime> runtime, AsyncOperations jobs) {
        this.runtime = runtime;
        this.jobs = jobs;
    }

    @PreDestroy void close() { waits.shutdownNow(); }

    public Set<String> operations() { return Set.of("downloads.wait_tasks","sdk.finish"); }

    public Object handle(String operation, Map<String,Object> args) {
        long start = System.nanoTime();
        return jobs.submit(waits, () -> {
            try {
                var root = runtime.getObject().open((String)args.get("root"),null);
                if (operation.equals("sdk.finish")) {
                    var transfer = (Map<String,Object>)args.get("transfer");
                    return Map.of("value",finish(root,transfer,(Number)args.get("timeout"),
                            Boolean.TRUE.equals(args.get("background")),start));
                }
                return waitFor(root, (List<?>)args.get("ids"), (Number)args.get("timeout"), start);
            } catch (IOException e) {
                throw new IllegalArgumentException("Cannot read transfer state: " + e.getMessage(), e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalArgumentException("Transfer wait interrupted",e);
            }
        });
    }

    /** A submitted background request returns immediately. Only completed transfers can be graded. */
    public Map<String,Object> finish(LocalRuntime.Root root, Map<String,Object> transfer, Number timeout,
                                     boolean background, long start) throws IOException, InterruptedException {
        var ids = (List<?>)transfer.get("task_ids");
        if (background || ids.isEmpty()) return transfer;
        var result = new LinkedHashMap<>(transfer);
        if ("queued".equals(result.get("status"))) result.putAll(waitFor(root,ids,timeout,start));
        if ("complete".equals(result.get("status"))) {
            Map<String,Object> policy = runtime.getObject().call("sdk.plan_policy",
                    Map.of("plan",result.get("plan"),"auto",true));
            result.put("status",policy.get("status"));
        }
        return result;
    }

    public Map<String,Object> waitFor(LocalRuntime.Root root, List<?> ids, Number timeout, long start)
            throws IOException, InterruptedException {
        if (ids.isEmpty()) return Map.of();
        var local = runtime.getObject();
        var endpoint = root.endpoint();
        while (timeout == null || System.nanoTime() - start < timeout.doubleValue() * 1e9) {
            List<Map<String,Object>> tasks;
            if (endpoint != null) {
                try {
                    tasks = root.exchange(endpoint,"/api/action/transfer_states",Map.of("ids",ids));
                } catch (ConnectException stopped) {
                    endpoint = root.endpoint();
                    if (endpoint != null) throw stopped;
                    continue;
                }
            } else {
                tasks = root.storage("downloads.selected_states", Map.of("ids",ids,"authorized",List.of()));
            }
            String status = local.call("downloads.wait",Map.of("statuses",
                    tasks.stream().map(t -> t.get("status")).distinct().toList()));
            if (!status.equals("waiting")) return Map.of("status",status,"tasks",tasks);
            Thread.sleep(200);
        }
        return Map.of("status","timeout","task_ids",ids);
    }
}
