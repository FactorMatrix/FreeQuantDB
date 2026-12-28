package org.freequantdb.infrastructure.execution;

/** Explicit failure raised when remote data-local execution cannot complete. Never silently falls back to SMB. */
public final class RemoteExecutionException extends RuntimeException {
    private final String code;

    public RemoteExecutionException(String code, String message) {
        super(message);
        this.code = code;
    }

    public RemoteExecutionException(String code, String message, Throwable cause) {
        super(message, cause);
        this.code = code;
    }

    public String code() {
        return code;
    }
}
