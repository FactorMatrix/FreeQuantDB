package org.freequantdb.core.storage;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.sqlite.SQLiteConfig;
import org.sqlite.SQLiteOpenMode;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

/** Run one bounded transaction against an existing data-root database. */
final class SqliteAccess {
    private SqliteAccess() {}

    @FunctionalInterface
    interface Operation {
        Object run(Connection connection) throws SQLException, JsonProcessingException;
    }

    static Object transaction(Object filename, boolean readOnly, Operation operation) {
        if (!(filename instanceof String name) || name.isEmpty())
            throw new IllegalArgumentException("Invalid database path");
        Path path = Path.of(name).toAbsolutePath();
        if (!Files.isRegularFile(path)) throw new IllegalArgumentException("Database is unavailable");
        SQLiteConfig config = new SQLiteConfig();
        config.setReadOnly(readOnly);
        config.resetOpenMode(SQLiteOpenMode.CREATE);
        config.setBusyTimeout(30_000);
        if (!readOnly) config.setTransactionMode(SQLiteConfig.TransactionMode.IMMEDIATE);
        try (var connection = DriverManager.getConnection("jdbc:sqlite:" + path, config.toProperties())) {
            connection.setAutoCommit(false);
            Object result = operation.run(connection);
            connection.commit();
            return result;
        } catch (SQLException | JsonProcessingException error) {
            throw new IllegalArgumentException("Database operation failed: " + error.getMessage(), error);
        }
    }
}
