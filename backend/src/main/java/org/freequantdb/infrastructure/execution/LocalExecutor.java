package org.freequantdb.infrastructure.execution;

import java.time.Duration;
import java.util.Map;
import java.util.function.Consumer;

/** In-process executor used by default when data is stored locally. */
public final class LocalExecutor implements DataExecutor {
    @FunctionalInterface
    public interface Handler {
        Map<String, Object> handle(Map<String, Object> payload, Consumer<Map<String, Object>> onProgress) throws Exception;
    }

    private final Map<String, Handler> handlers;

    public LocalExecutor(Map<String, Handler> handlers) {
        this.handlers = Map.copyOf(handlers);
    }

    @Override
    public String mode() {
        return ExecutionConfig.MODE_LOCAL;
    }

    @Override
    public Map<String, Object> execute(
            String operation,
            Map<String, Object> payload,
            Duration timeout,
            Consumer<Map<String, Object>> onProgress) {
        Handler handler = handlers.get(operation);
        if (handler == null) {
            throw new IllegalArgumentException("Unsupported local execution operation: " + operation);
        }
        try {
            return handler.handle(payload, onProgress == null ? ignored -> {} : onProgress);
        } catch (RuntimeException error) {
            throw error;
        } catch (Exception error) {
            throw new RuntimeException(error.getMessage(), error);
        }
    }
}
