package org.freequantdb.core.management;

import jakarta.annotation.PreDestroy;
import org.freequantdb.core.gateway.NativeBridge;
import org.freequantdb.core.gateway.RequestAdmission;
import org.freequantdb.core.storage.WorkerRoot;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/** Supervise the host provider, root identity and idle shutdown while the SDK process owns OS signals. */
@Service
final class WorkerSupervision implements ManagementDomain {
    private final NativeBridge bridge;
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private final Map<String, Monitor> monitors = new ConcurrentHashMap<>();

    private final RequestAdmission admission;

    WorkerSupervision(NativeBridge bridge, RequestAdmission admission) {
        this.bridge = bridge;
        this.admission = admission;
    }

    @Override public Set<String> operations() { return Set.of("worker.monitor_start", "worker.monitor_close"); }

    @Override public Object handle(String operation, Map<String, Object> args) {
        String callback = (String) args.get("callback");
        if (operation.equals("worker.monitor_close")) {
            Monitor state = monitors.remove(callback);
            if (state != null) state.close();
            return true;
        }
        monitors.computeIfAbsent(callback, key -> new Monitor(key, Path.of((String) args.get("root"))));
        return true;
    }

    @PreDestroy void close() {
        monitors.values().forEach(Monitor::close);
        monitors.clear();
        timer.shutdownNow();
    }

    private final class Monitor implements Runnable {
        final String callback;
        final WorkerRoot guard;
        final ScheduledFuture<?> loop;
        long lastWork = System.nanoTime();
        final long earliest = lastWork + TimeUnit.SECONDS.toNanos(5);

        Monitor(String callback, Path root) {
            this.callback = callback;
            this.guard = new WorkerRoot(root);
            loop = timer.scheduleWithFixedDelay(this, 200, 200, TimeUnit.MILLISECONDS);
        }

        Object call(String action, Object value) throws IOException {
            var reply = bridge.invoke("job.execute", Map.of("callback", callback, "action", action, "value", value));
            if (reply.status() != 200)
                throw new IOException(reply.value() instanceof Map<?, ?> error ? String.valueOf(error.get("error")) : "Worker supervision callback failed");
            return reply.value();
        }

        public void run() {
            try {
                try { guard.checked(); }
                catch (IllegalArgumentException changed) {
                    call("storage_unavailable", changed.getMessage());
                    close();
                    return;
                }
                var observation = (Map<?, ?>) call("observe", Map.of());
                if (observation.get("parent_pid") instanceof Number pid && !WorkerProcesses.alive(pid.longValue()))
                    call("stop_provider", pid.longValue());
                long now = System.nanoTime();
                if (Boolean.TRUE.equals(observation.get("busy"))) lastWork = now;
                else if (now >= earliest && now - lastWork >= TimeUnit.SECONDS.toNanos(3)) {
                    if (!admission.reserve(0)) { lastWork = now; return; }
                    boolean stop = false;
                    try {
                        stop = Boolean.TRUE.equals(call("stop_if_idle", Map.of()));
                        if (stop) close();
                        else lastWork = now;
                    } finally { admission.finish(stop); }
                }
            } catch (IOException | RuntimeException error) {
                if (Thread.currentThread().isInterrupted()) return;
                try { call("shutdown", String.valueOf(error.getMessage())); }
                catch (IOException ignored) {}
                close();
            }
        }

        void close() { loop.cancel(true); }
    }
}
