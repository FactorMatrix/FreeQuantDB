package org.freequantdb.runtime;

import org.freequantdb.modules.download.service.DownloadManagement;
import org.freequantdb.modules.query.service.ReadPolicy;
import org.freequantdb.modules.transfer.service.TransferWorker;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.common.SdkOperation;

import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.net.ConnectException;
import java.util.*;
import java.util.concurrent.*;

/** Observe only the requested identities. Waiting never starts or reauthorizes a transfer. */
@Service
@SuppressWarnings("unchecked")
public final class TransferWait {
    private final DownloadManagement downloadManagement;
    private final ReadPolicy readPolicy;
    private final TransferWorker transferWorker;

    private final ObjectProvider<LocalRuntime> runtime;
    private final AsyncOperations jobs;
    private final ExecutorService waits = Executors.newFixedThreadPool(8);

    public TransferWait(ObjectProvider<LocalRuntime> runtime, AsyncOperations jobs,
            DownloadManagement downloadManagement,
            ReadPolicy readPolicy,
            TransferWorker transferWorker) {
        this.downloadManagement = downloadManagement;
        this.readPolicy = readPolicy;
        this.transferWorker = transferWorker;
        this.runtime = runtime;
        this.jobs = jobs;
    }

    @PreDestroy void close() { waits.shutdownNow(); }

    @SdkOperation("downloads.wait_tasks")
    public CompletableFuture<Map<String,Object>> waitTasks(Map<String,Object> args) {
        return observe((String)args.get("root"), (root,start) ->
                waitFor(root, (List<?>)args.get("ids"), (Number)args.get("timeout"), start));
    }

    @SdkOperation("sdk.finish")
    public CompletableFuture<Map<String,Object>> sdkFinish(Map<String,Object> args) {
        return observe((String)args.get("root"), (root,start) ->
                Map.of("value", finish(root, (Map<String,Object>)args.get("transfer"),
                        (Number)args.get("timeout"), Boolean.TRUE.equals(args.get("background")), start)));
    }

    @FunctionalInterface
    private interface Observation {
        Map<String,Object> read(LocalRuntime.Root root, long start) throws IOException, InterruptedException;
    }

    private CompletableFuture<Map<String,Object>> observe(String path, Observation operation) {
        long start = System.nanoTime();
        return jobs.submit(waits, () -> {
            try {
                return operation.read(runtime.getObject().open(path, null), start);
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
            Map<String,Object> policy = ((Map<String,Object>) readPolicy.planPolicy(Map.of("plan",result.get("plan"),"auto",true)));
            result.put("status",policy.get("status"));
        }
        return result;
    }

    public Map<String,Object> waitFor(LocalRuntime.Root root, List<?> ids, Number timeout, long start)
            throws IOException, InterruptedException {
        if (ids.isEmpty()) return Map.of();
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
                tasks = ((List<Map<String,Object>>) transferWorker.selectedStates(root.databaseArgs(Map.of("ids",ids,"authorized",List.of()))));
            }
            String status = ((String) downloadManagement.downloadsWait(Map.of("statuses",
                    tasks.stream().map(t -> t.get("status")).distinct().toList())));
            if (!status.equals("waiting")) return Map.of("status",status,"tasks",tasks);
            Thread.sleep(200);
        }
        return Map.of("status","timeout","task_ids",ids);
    }
}
