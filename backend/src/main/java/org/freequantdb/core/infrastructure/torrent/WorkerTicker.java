package org.freequantdb.core.torrent;

import jakarta.annotation.PreDestroy;
import org.freequantdb.core.gateway.NativeBridge;
import org.freequantdb.core.management.ManagementDomain;
import org.freequantdb.core.storage.WorkerRoot;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Drive native alerts and bounded background work for each explicitly started data-root owner. */
@Service
public final class WorkerTicker implements ManagementDomain {
    private static final Logger LOG = Logger.getLogger(WorkerTicker.class.getName());
    private final Map<String, Loop> owners = new ConcurrentHashMap<>();
    private final TorrentSessions sessions;
    private final NativeBridge bridge;

    public WorkerTicker(TorrentSessions sessions, NativeBridge bridge) { this.sessions = sessions; this.bridge = bridge; }

    @Override public Set<String> operations() { return Set.of("worker.tick_start", "worker.tick_bind", "worker.tick_close"); }

    @Override public Object handle(String operation, Map<String,Object> args) {
        String key = (String)args.get("callback");
        if (operation.equals("worker.tick_close")) {
            Loop loop = owners.remove(key);
            if (loop != null) loop.close();
        } else if (operation.equals("worker.tick_bind")) {
            Loop loop = owners.get(key);
            if (loop != null) loop.session = (String)args.get("session");
        } else {
            owners.computeIfAbsent(key, ignored -> new Loop(key, Path.of((String)args.get("root")),
                    (String)args.get("session")));
        }
        return true;
    }

    @PreDestroy void shutdown() { owners.values().forEach(Loop::close); owners.clear(); }

    private final class Loop implements Runnable {
        final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
        final String callback;
        final WorkerRoot root;
        volatile String session;
        volatile boolean closed;
        long checkSubscriptionsAt;

        Loop(String callback, Path path, String session) {
            this.callback = callback;
            this.root = new WorkerRoot(path);
            this.session = session;
            timer.schedule(this, 0, TimeUnit.MILLISECONDS);
        }

        void close() { closed = true; timer.shutdownNow(); }

        public void run() {
            if (closed) return;
            String id = session;
            long delay = id == null ? 250 : 100;
            try {
                try { root.checked(); }
                catch (IllegalArgumentException missing) {
                    bridge.invoke("job.execute", Map.of("callback",callback,"root_error",missing.getMessage()));
                    close();
                    return;
                }
                var request = new java.util.HashMap<String,Object>();
                request.put("callback",callback);
                long now = System.nanoTime();
                boolean due = now >= checkSubscriptionsAt;
                if (due) checkSubscriptionsAt = now + TimeUnit.SECONDS.toNanos(1);
                request.put("schedule_due",due);
                if (id != null) {
                    sessions.withSession(id, nativeSession -> { nativeSession.poll(); return true; });
                    request.put("polled",id);
                }
                var reply = bridge.invoke("job.execute",request);
                if (reply.status() != 200 && !closed) throw new IOException(String.valueOf(reply.value()));
            } catch (IOException | RuntimeException failure) {
                if (!closed) LOG.log(Level.WARNING, "Data worker iteration failed",failure);
            } finally {
                if (!closed) {
                    try { timer.schedule(this,delay,TimeUnit.MILLISECONDS); }
                    catch (java.util.concurrent.RejectedExecutionException stopping) { if (!closed) throw stopping; }
                }
            }
        }
    }
}
