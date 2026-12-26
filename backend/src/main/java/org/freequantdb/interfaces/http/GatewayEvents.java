package org.freequantdb.interfaces.http;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.AsyncContext;
import jakarta.servlet.AsyncEvent;
import jakarta.servlet.AsyncListener;
import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.WriteListener;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.freequantdb.security.GatewayLeases;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/** Heartbeats belong to one listener. No worker thread or admission slot is held by an idle tab. */
final class GatewayEvents implements AutoCloseable {
    private final GatewayLeases leases;
    private final String owner;
    private final ObjectMapper json;
    private final Supplier<Map<String, Object>> metadata;
    private final Set<Stream> streams = ConcurrentHashMap.newKeySet();
    private final java.util.concurrent.ScheduledExecutorService timer =
            Executors.newSingleThreadScheduledExecutor(r -> {
                var thread = new Thread(r, "fqdb-browser-events");
                thread.setDaemon(true);
                return thread;
            });
    private boolean closed;

    GatewayEvents(GatewayLeases leases, String owner, ObjectMapper json) {
        this(leases, owner, json, Map::of);
    }

    GatewayEvents(GatewayLeases leases, String owner, ObjectMapper json, Supplier<Map<String, Object>> metadata) {
        this.leases = leases;
        this.owner = owner;
        this.json = json;
        this.metadata = metadata == null ? Map::of : metadata;
        timer.scheduleWithFixedDelay(() -> streams.forEach(Stream::send), 2, 2, TimeUnit.SECONDS);
    }

    synchronized boolean attach(HttpServletRequest request, HttpServletResponse response, String id) throws IOException {
        if (closed) return false;
        var output = response.getOutputStream();
        String connection = leases.attach(owner, id);
        if (connection == null) return false;
        response.setContentType("text/event-stream; charset=utf-8");
        response.setHeader("X-Accel-Buffering", "no");
        var context = request.startAsync();
        context.setTimeout(0);
        var stream = new Stream(context, output, id, connection);
        streams.add(stream);
        context.addListener(stream);
        output.setWriteListener(stream);
        return true;
    }

    @Override public synchronized void close() {
        closed = true;
        timer.shutdownNow();
        streams.forEach(Stream::finish);
    }

    private final class Stream implements AsyncListener, WriteListener {
        private final AsyncContext context;
        private final ServletOutputStream output;
        private final String id, connection;
        private final AtomicBoolean writing = new AtomicBoolean();

        Stream(AsyncContext context, ServletOutputStream output, String id, String connection) {
            this.context = context;
            this.output = output;
            this.id = id;
            this.connection = connection;
        }

        void send() {
            if (!writing.compareAndSet(false, true)) return;
            try {
                if (!streams.contains(this) || !output.isReady()) return;
                var state = leases.heartbeat(owner, id, true);
                var payload = new LinkedHashMap<String, Object>();
                payload.put("session_id", state.id());
                payload.put("active", state.active());
                if (state.browserSeen() != null) payload.put("browser_seen", state.browserSeen());
                if (state.active()) {
                    try {
                        Map<String, Object> extra = metadata.get();
                        if (extra != null && !extra.isEmpty()) payload.putAll(extra);
                    } catch (RuntimeException ignored) {}
                }
                output.write(("data: " + json.writeValueAsString(payload) + "\n\n").getBytes(StandardCharsets.UTF_8));
                output.flush();
                if (!state.active()) finish();
            } catch (IOException | RuntimeException disconnected) {
                finish();
            } finally {
                writing.set(false);
            }
        }

        void finish() {
            if (!streams.remove(this)) return;
            leases.detach(owner, id, connection);
            try { context.complete(); } catch (IllegalStateException alreadyComplete) { /* container finished */ }
        }

        @Override public void onWritePossible() { send(); }
        @Override public void onError(Throwable error) { finish(); }
        @Override public void onError(AsyncEvent event) { finish(); }
        @Override public void onTimeout(AsyncEvent event) { finish(); }
        @Override public void onComplete(AsyncEvent event) { finish(); }
        @Override public void onStartAsync(AsyncEvent event) { }
    }
}
