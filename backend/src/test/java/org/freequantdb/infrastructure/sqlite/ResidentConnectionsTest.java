package org.freequantdb.infrastructure.sqlite;

import org.freequantdb.common.StorageException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import static org.junit.jupiter.api.Assertions.*;

class ResidentConnectionsTest {
    @Test void reuseIsRootScopedAndFailedWritesAreRolledBack(@TempDir Path root) throws Exception {
        var a = root.resolve("a.db").toString();
        var b = root.resolve("b.db").toString();
        SqliteAccess.initialize(a);
        SqliteAccess.initialize(b);
        Connection first;
        try (var one = ResidentConnections.open(a); var two = ResidentConnections.open(b)) {
            first = SqliteAccess.transaction(a, true, c -> c);
            assertSame(first, SqliteAccess.transaction(a, true, c -> c));
            assertNotSame(first, SqliteAccess.transaction(b, true, c -> c));
            assertNotSame(first, SqliteAccess.transaction(a, false, c -> c));
            var failure = assertThrows(StorageException.class, () ->
                    SqliteAccess.transaction(a, false, c -> {
                        try (var statement = c.createStatement()) {
                            statement.execute("INSERT INTO datasets VALUES('synthetic','{}')");
                            throw new SQLException("private driver details");
                        }
                    }));
            assertFalse(failure.getMessage().contains("private"));
            int count = SqliteAccess.transaction(a, true, c -> {
                try (var statement = c.createStatement(); var result = statement.executeQuery("SELECT count(*) FROM datasets")) {
                    return result.getInt(1);
                }
            });
            assertEquals(0, count);
        }
        assertTrue(first.isClosed());
    }
}
