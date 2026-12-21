package org.freequantdb.common;

/** Public storage failures do not disclose SQL, file paths or underlying driver details. */
public final class StorageException extends RuntimeException {
    public StorageException(Throwable cause) {
        super("Local storage is unavailable", cause);
    }
}
