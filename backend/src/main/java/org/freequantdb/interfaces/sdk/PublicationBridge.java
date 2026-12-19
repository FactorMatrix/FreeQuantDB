package org.freequantdb.interfaces.sdk;

import org.freequantdb.modules.publication.service.PublicationCodec;

import java.io.IOException;
import java.io.PrintStream;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

/** Private SDK pipe for the caller-supplied publication codec. Never connected by service run. */
@Component
public final class PublicationBridge implements PublicationCodec {
    private final ObjectMapper mapper;
    private final AtomicLong sequence = new AtomicLong();
    private final ConcurrentHashMap<String, CompletableFuture<Reply>> waiting = new ConcurrentHashMap<>();
    private volatile PrintStream pipe;

    public PublicationBridge(ObjectMapper mapper) { this.mapper = mapper; }

    public void connect(PrintStream output) { pipe = output; }

    @Override public Reply invoke(Map<String, ?> arguments) throws IOException {
        String id = "!" + sequence.incrementAndGet();
        var future = new CompletableFuture<Reply>();
        waiting.put(id, future);
        try {
            var bytes = mapper.writeValueAsBytes(Map.of("operation", "publication.codec", "args", arguments));
            var output = pipe;
            if (output == null) throw new IOException("Publication codec disconnected");
            synchronized (output) {
                output.print(id + "\t");
                output.write(bytes);
                output.write('\n');
                output.flush();
                if (output.checkError()) throw new IOException("Publication pipe closed");
            }
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Request interrupted", e);
        } catch (ExecutionException e) {
            throw new IOException("Publication codec disconnected", e.getCause());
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
        waiting.values().forEach(future -> future.completeExceptionally(new IOException("Publication codec disconnected")));
    }
}
