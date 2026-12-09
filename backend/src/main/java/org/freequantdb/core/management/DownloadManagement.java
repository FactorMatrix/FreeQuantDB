package org.freequantdb.core.management;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.springframework.stereotype.Service;

@Service
public class DownloadManagement implements ManagementDomain {
    private static final Set<String> ACTIVE = Set.of(
            "downloading", "checking", "waiting_peers", "fetching_metadata",
            "waiting_metadata_peers", "preparing");
    private static final Set<String> FINISHED = Set.of("complete", "failed", "cancelled");

    @Override
    public Set<String> operations() {
        return Set.of("downloads.list", "downloads.queue", "downloads.failure", "downloads.control");
    }

    @Override
    public Object handle(String operation, Map<String, Object> arguments) {
        return switch (operation) {
            case "downloads.list" -> list(arguments);
            case "downloads.queue" -> queue(arguments);
            case "downloads.failure" -> failure(arguments);
            case "downloads.control" -> control((String) arguments.get("operation"));
            default -> throw new IllegalArgumentException("Unknown download operation: " + operation);
        };
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> rows(Map<String, Object> arguments) {
        return (List<Map<String, Object>>) arguments.get("rows");
    }

    private static boolean matches(Object filter, Object candidate) {
        return filter == null || "".equals(filter) || Objects.equals(filter, candidate);
    }

    private record GroupKey(Object dataset, Object frequency, String month) {}

    private static final class Group {
        int size;
        int subscriptions;
        long knownSize;
        long weight;
        double progress;
        double weightedProgress;
        boolean sizesKnown = true;
        final Map<String, Integer> counts = new LinkedHashMap<>();

        void add(Map<String, Object> task) {
            size++;
            if ("subscription".equals(task.get("origin"))) {
                subscriptions++;
            }
            counts.merge((String) task.get("status"), 1, Integer::sum);
            double progressValue = ((Number) task.get("progress")).doubleValue();
            progress += progressValue;
            if (task.get("size") instanceof Number value) {
                long bytes = value.longValue();
                long itemWeight = Math.max(bytes, 1);
                knownSize += bytes;
                weight += itemWeight;
                weightedProgress += progressValue * itemWeight;
            } else {
                sizesKnown = false;
            }
        }

        Map<String, Object> report(GroupKey key) {
            Map<String, Object> result = new HashMap<>();
            result.put("dataset", key.dataset());
            result.put("frequency", key.frequency());
            result.put("month", key.month());
            result.put("total", size);
            result.put("subscription_tasks", subscriptions);
            result.put("counts", counts);
            result.put("progress", sizesKnown ? weightedProgress / weight : progress / size);
            result.put("size", sizesKnown ? knownSize : null);
            return result;
        }
    }

    private static String period(Map<String, Object> task) {
        if ("year".equals(task.get("period_kind"))) {
            return (String) task.get("period");
        }
        String date = (String) task.get("date");
        return date == null || date.isEmpty() ? "—" : date.substring(0, Math.min(7, date.length()));
    }

    private static Map<String, Object> list(Map<String, Object> args) {
        Object statusGroup = args.get("status_group");
        if (!matches(statusGroup, "active")) {
            throw new IllegalArgumentException("无效的下载任务状态分类。");
        }
        List<Map<String, Object>> selected = new ArrayList<>();
        Map<GroupKey, Group> groups = new LinkedHashMap<>();
        Map<String, Integer> counts = new LinkedHashMap<>();
        String month = (String) args.get("month");
        for (Map<String, Object> task : rows(args)) {
            String state = (String) task.get("status");
            String period = period(task);
            Object dataset = task.get("dataset");
            Object frequency = task.get("frequency");
            if (!matches(args.get("dataset"), dataset) || !matches(args.get("frequency"), frequency)
                    || !matches(args.get("status"), state) || ("active".equals(statusGroup) && FINISHED.contains(state))
                    || (month != null && !period.startsWith(month)) || !matches(args.get("exact_month"), period)) {
                continue;
            }
            selected.add(task);
            groups.computeIfAbsent(new GroupKey(dataset, frequency, period), key -> new Group()).add(task);
            counts.merge(state, 1, Integer::sum);
        }
        List<Map<String, Object>> reports = groups.entrySet().stream()
                .map(group -> group.getValue().report(group.getKey())).toList();
        int offset = Math.min(selected.size(), ((Number) args.get("offset")).intValue());
        int limit = ((Number) args.get("limit")).intValue();
        return Map.of("items", selected.subList(offset, Math.min(selected.size(), offset + limit)),
                "total", selected.size(), "groups", reports, "counts", counts);
    }

    private static Map<String, Object> queue(Map<String, Object> args) {
        double timestamp = ((Number) args.get("timestamp")).doubleValue();
        double checkAfter = Double.POSITIVE_INFINITY;
        List<Map<String, Object>> actions = new ArrayList<>();
        int active = 0;
        for (Map<String, Object> task : rows(args)) {
            String status = (String) task.get("status");
            if (ACTIVE.contains(status)) {
                active++;
            }
            boolean requeue = false;
            if ("retry_wait".equals(status)) {
                double due = ((Number) task.get("next_retry")).doubleValue();
                if (timestamp >= due) {
                    requeue = true;
                    status = "queued";
                } else {
                    checkAfter = Math.min(checkAfter, due);
                }
            }
            actions.add(Map.of("id", task.get("id"), "status", status, "requeue", requeue,
                    "preparing", "preparing".equals(status), "queued", "queued".equals(status),
                    "keep_pending", "queued".equals(status) || "retry_wait".equals(status)));
        }
        int slots = Math.max(0, ((Number) args.get("max_active")).intValue() - active);
        Map<String, Object> plan = new HashMap<>();
        plan.put("slots", slots);
        plan.put("actions", actions);
        plan.put("check_after", Double.isFinite(checkAfter) ? checkAfter : null);
        return plan;
    }

    private static Map<String, Object> failure(Map<String, Object> args) {
        boolean retry = Boolean.TRUE.equals(args.get("retry"))
                && ((Number) args.get("attempts")).intValue() <= ((Number) args.get("max_retries")).intValue();
        double nextRetry = ((Number) args.get("timestamp")).doubleValue()
                + ((Number) args.get("retry_interval")).doubleValue();
        return Map.of("retry", retry, "status", retry ? "retry_wait" : "failed", "next_retry", nextRetry);
    }

    private static Map<String, Object> control(String operation) {
        return switch (operation) {
            case "pause" -> Map.of("authorize", false, "status", "paused");
            case "cancel" -> Map.of("authorize", false, "status", "cancelled");
            case "resume", "retry" -> Map.of("authorize", true, "status", "queued");
            default -> throw new IllegalArgumentException("Unknown task operation");
        };
    }
}
