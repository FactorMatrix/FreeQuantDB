package org.freequantdb.core.storage;

import org.freequantdb.core.management.ManagementDomain;
import org.freequantdb.core.management.DownloadManagement;
import org.sqlite.SQLiteConfig;
import org.sqlite.SQLiteOpenMode;
import org.springframework.stereotype.Service;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/** Read task activity and manage finished history in the existing data-root database. */
@Service
public class TaskStorage implements ManagementDomain {
    @Override
    public Set<String> operations() {
        return Set.of("storage.task_activity", "storage.remove_task_history", "storage.clear_task_history");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        if (!(args.get("path") instanceof String name) || name.isEmpty()) {
            throw new IllegalArgumentException("Invalid task activity request");
        }
        boolean read = operation.equals("storage.task_activity");
        if (read && !(args.get("include_failed") instanceof Boolean))
            throw new IllegalArgumentException("Invalid task activity request");
        Path path = Path.of(name).toAbsolutePath();
        if (!Files.isRegularFile(path)) throw new IllegalArgumentException("Task database is unavailable");
        SQLiteConfig config = new SQLiteConfig();
        config.setReadOnly(read);
        config.resetOpenMode(SQLiteOpenMode.CREATE);
        config.setBusyTimeout(30_000);
        if (!read) config.setTransactionMode(SQLiteConfig.TransactionMode.IMMEDIATE);
        try (var connection = DriverManager.getConnection("jdbc:sqlite:" + path, config.toProperties())) {
            connection.setAutoCommit(false);
            if (!read) {
                Object result = changeHistory(connection, operation, args);
                connection.commit();
                return result;
            }
            var ids = new ArrayList<String>();
            try (var statement = connection.prepareStatement("SELECT id FROM tasks WHERE status='downloading'");
                    var rows = statement.executeQuery()) {
                while (rows.next()) ids.add(rows.getString(1));
            }
            var result = new LinkedHashMap<String, Object>();
            result.put("ids", ids);
            if (Boolean.TRUE.equals(args.get("include_failed"))) {
                try (var statement = connection.prepareStatement(
                        "SELECT count(*) FROM tasks WHERE status='failed' "
                        + "AND NOT EXISTS (SELECT 1 FROM hidden_task_history WHERE id=tasks.id)");
                        var rows = statement.executeQuery()) {
                    rows.next();
                    result.put("failed", rows.getLong(1));
                }
            }
            connection.commit();
            return result;
        } catch (SQLException error) {
            throw new IllegalArgumentException("Task database operation failed: " + error.getMessage(), error);
        }
    }

    private static Object changeHistory(java.sql.Connection connection, String operation, Map<String, Object> args)
            throws SQLException {
        if (operation.equals("storage.remove_task_history")) {
            if (!(args.get("id") instanceof String id) || id.isEmpty())
                throw new IllegalArgumentException("缺少下载任务编号。");
            String status;
            try (var statement = connection.prepareStatement("SELECT status FROM tasks WHERE id=?")) {
                statement.setString(1, id);
                try (var rows = statement.executeQuery()) {
                    if (!rows.next()) throw new IllegalArgumentException("找不到下载任务。");
                    status = rows.getString(1);
                }
            }
            if (status == null || !DownloadManagement.finishedStates().contains(status))
                throw new IllegalArgumentException("只能删除已结束的下载记录。");
            try (var statement = connection.prepareStatement("INSERT OR IGNORE INTO hidden_task_history VALUES(?)")) {
                statement.setString(1, id);
                return Map.of("removed", statement.executeUpdate());
            }
        }
        var statuses = DownloadManagement.finishedStates().stream().sorted().toList();
        String parameters = String.join(",", java.util.Collections.nCopies(statuses.size(), "?"));
        try (var statement = connection.prepareStatement(
                "INSERT OR IGNORE INTO hidden_task_history SELECT id FROM tasks WHERE status IN (" + parameters + ")")) {
            for (int i = 0; i < statuses.size(); i++) statement.setString(i + 1, statuses.get(i));
            return Map.of("removed", statement.executeUpdate());
        }
    }
}
