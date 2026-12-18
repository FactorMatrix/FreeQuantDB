package org.freequantdb.interfaces.http;

import java.io.IOException;
import java.io.PrintStream;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

/** Native I/O callbacks share the worker's private pipe. Completion never occupies a management thread. */
@Component
public final class NativeBridge {
    private final ObjectMapper mapper;
    private final AtomicLong sequence = new AtomicLong();
    private final ConcurrentHashMap<String, CompletableFuture<Reply>> waiting = new ConcurrentHashMap<>();
    private volatile PrintStream pipe;
    public record Reply(int status, Object value) {}

    public NativeBridge(ObjectMapper mapper) { this.mapper = mapper; }

    public boolean connected() { return pipe != null; }

    public void connect(PrintStream output) { pipe = output; }

    public Reply invoke(String op, Map<String, ?> arguments) throws IOException {
        String id = "!" + sequence.incrementAndGet();
        var future = new CompletableFuture<Reply>();
        waiting.put(id, future);
        try {
            var bytes = mapper.writeValueAsBytes(Map.of("operation", op, "args", arguments));
            var output = pipe;
            if (output == null) throw new IOException("Native worker disconnected");
            synchronized (output) {
                output.print(id + "\t");
                output.write(bytes);
                output.write('\n');
                output.flush();
                if (output.checkError()) throw new IOException("Native pipe closed");
            }
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Request interrupted", e);
        } catch (ExecutionException e) {
            throw new IOException("Native worker disconnected", e.getCause());
        } finally {
            waiting.remove(id);
        }
    }

    public void complete(String line) throws IOException {
        int separator = line.indexOf('\t');
        var future = waiting.get(line.substring(0, separator));
        if (future != null) future.complete(mapper.readValue(line.substring(separator + 1), Reply.class));
    }

    public void disconnect() {
        pipe = null;
        waiting.values().forEach(future -> future.completeExceptionally(new IOException("Native worker disconnected")));
    }
}
