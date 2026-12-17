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

    public Set<String> operations() { return Set.of("downloads.wait_tasks"); }

    public Object handle(String operation, Map<String,Object> args) {
        long start = System.nanoTime();
        return jobs.submit(waits, () -> {
            try {
                var root = runtime.getObject().open((String)args.get("root"),null);
                return waitFor(root, (List<?>)args.get("ids"), (Number)args.get("timeout"), start);
            } catch (IOException e) {
                throw new IllegalArgumentException("Cannot read transfer state: " + e.getMessage(), e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalArgumentException("Transfer wait interrupted",e);
            }
        });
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
                List<Map<String,Object>> rows = root.storage("storage.task_by_ids", Map.of("ids",ids));
                var records = new HashMap<Object,Map<String,Object>>();
                for (var row : rows) records.put(row.get("id"),row);
                if (!records.keySet().containsAll(ids)) throw new IllegalArgumentException("Selected transfer task no longer exists");
                tasks = local.call("downloads.task_views", Map.of("tasks",ids.stream().map(records::get).toList(),
                        "authorized",List.of()));
            }
            String status = local.call("downloads.wait",Map.of("statuses",
                    tasks.stream().map(t -> t.get("status")).distinct().toList()));
            if (!status.equals("waiting")) return Map.of("status",status,"tasks",tasks);
            Thread.sleep(200);
        }
        return Map.of("status","timeout","task_ids",ids);
    }
}
