package org.freequantdb.modules.download.model;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Strongly-typed domain models for task queries, updates, activity snapshots, and grouped
 * download summaries, replacing untyped {@code Map<String, Object>} parameter bags in
 * {@code TaskStorage}.
 */
public final class TaskModels {
    public static final Set<String> ALLOWED_UPDATE_FIELDS =
            Set.of("status", "reason", "progress", "attempts", "next_retry", "metrics");

    private TaskModels() {}

    public record TaskActivity(List<String> ids, Long failed) {
        public Map<String, Object> toMap() {
            var result = new LinkedHashMap<String, Object>();
            result.put("ids", ids);
            if (failed != null) result.put("failed", failed);
            return result;
        }
    }

    public record TaskFilter(String scope, String status, String exactMonth, String month, String statusGroup) {
        public static TaskFilter fromMap(Map<String, Object> filters) {
            if (filters == null || filters.isEmpty()) {
                return new TaskFilter(null, null, null, null, null);
            }
            return new TaskFilter(
                    nonEmpty(filters.get("scope")),
                    nonEmpty(filters.get("status")),
                    nonEmpty(filters.get("exact_month")),
                    nonEmpty(filters.get("month")),
                    nonEmpty(filters.get("status_group")));
        }

        private static String nonEmpty(Object raw) {
            return raw instanceof String s && !s.isEmpty() ? s : null;
        }
    }

    public record TaskGroupReport(
            String scope,
            String month,
            int total,
            int subscriptionTasks,
            Map<String, Integer> counts,
            Long size,
            double progress) {
        public Map<String, Object> toMap() {
            var result = new LinkedHashMap<String, Object>();
            result.put("scope", scope);
            result.put("month", month);
            result.put("total", total);
            result.put("subscription_tasks", subscriptionTasks);
            result.put("counts", counts);
            result.put("size", size);
            result.put("progress", progress);
            return result;
        }
    }

    public record TaskUpdate(String id, Map<String, Object> values) {
        public static TaskUpdate fromArgs(Map<String, Object> args) {
            if (args == null || !(args.get("values") instanceof Map<?, ?> raw)) {
                throw new IllegalArgumentException("Invalid task update");
            }
            var validated = new LinkedHashMap<String, Object>();
            for (var entry : raw.entrySet()) {
                if (!(entry.getKey() instanceof String key) || !ALLOWED_UPDATE_FIELDS.contains(key)) {
                    throw new IllegalArgumentException("Invalid task update");
                }
                validated.put(key, entry.getValue());
            }
            return new TaskUpdate(args.get("id") == null ? null : String.valueOf(args.get("id")), validated);
        }
    }
}
