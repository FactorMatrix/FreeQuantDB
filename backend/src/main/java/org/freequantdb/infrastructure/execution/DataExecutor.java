package org.freequantdb.infrastructure.execution;

import java.time.Duration;
import java.util.Map;
import java.util.function.Consumer;

/** Executes whole data-side batch operations locally or on the remote storage host. */
public interface DataExecutor {
    String mode();

    default Map<String, Object> execute(String operation, Map<String, Object> payload, Duration timeout) {
        return execute(operation, payload, timeout, progress -> {});
    }

    Map<String, Object> execute(
            String operation,
            Map<String, Object> payload,
            Duration timeout,
            Consumer<Map<String, Object>> onProgress);
}
