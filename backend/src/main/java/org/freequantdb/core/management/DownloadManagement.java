package org.freequantdb.core.management;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Stream;

import org.springframework.stereotype.Service;

@Service
public class DownloadManagement implements ManagementDomain {
    private static final Set<String> ACTIVE = Set.of(
            "downloading", "checking", "waiting_peers", "fetching_metadata",
            "waiting_metadata_peers", "preparing");
    private static final Set<String> FINISHED = Set.of("complete", "failed", "cancelled");
    public static Set<String> finishedStates() { return FINISHED; }
    private static final List<String> WORK = Stream.concat(ACTIVE.stream(), Stream.of("queued", "retry_wait"))
            .sorted().toList();

    static boolean permitsLocalVerification(Object status) {
        return status == null || "paused".equals(status) || FINISHED.contains(status);
    }

    static boolean inProgress(Object status) {
        return WORK.contains(status) || "validating".equals(status) || "moving".equals(status);
    }

    @Override
    public Set<String> operations() {
        return Set.of("downloads.list", "downloads.queue", "downloads.failure", "downloads.control",
                "downloads.rules", "downloads.resume", "downloads.project", "downloads.observe", "downloads.plan_view",
                "downloads.runtime_totals", "downloads.wait", "downloads.begin", "downloads.native_attempt",
                "downloads.rollup_eligible", "downloads.rollup_authorize", "downloads.rollup_matches");
    }

    @Override
    public Object handle(String operation, Map<String, Object> arguments) {
        return switch (operation) {
            case "downloads.list" -> list(arguments);
            case "downloads.queue" -> queue(arguments);
            case "downloads.failure" -> failure(arguments);
            case "downloads.control" -> control((String) arguments.get("operation"));
            case "downloads.rules" -> Map.of("active", ACTIVE, "work", WORK, "finished", FINISHED);
            case "downloads.resume" -> Map.of("from", ACTIVE, "status", "queued", "reason", "explicit_restart_resume");
            case "downloads.project" -> project(arguments);
            case "downloads.observe" -> rows(arguments).stream().map(row -> observe(row,
                    ((Number) arguments.get("peer_timeout")).doubleValue())).toList();
            case "downloads.plan_view" -> planView(arguments);
            case "downloads.runtime_totals" -> runtimeTotals(arguments);
            case "downloads.wait" -> waitStatus((List<?>) arguments.get("statuses"));
            case "downloads.begin" -> begin(arguments);
            case "downloads.native_attempt" -> nativeAttempt(arguments);
            case "downloads.rollup_eligible" -> !"day".equals(arguments.get("kind"))
                    && (arguments.get("expected") == null || Objects.equals(arguments.get("expected"), arguments.get("hash"))
                    && present(arguments.get("recipe")));
            case "downloads.rollup_authorize" -> authorizeRollup(arguments);
            case "downloads.rollup_matches" -> matchesRollup(arguments);
            default -> throw new IllegalArgumentException("Unknown download operation: " + operation);
        };
    }

    private static boolean on(Map<String, Object> args, String name) {
        return Boolean.TRUE.equals(args.get(name));
    }

    private static boolean present(Object value) {
        return value instanceof Map<?, ?> map && !map.isEmpty();
    }

    private static String waitStatus(List<?> states) {
        if (states.stream().anyMatch(state -> state != null && Set.of("failed", "cancelled", "paused").contains(state))) {
            return "failed";
        }
        return states.stream().allMatch("complete"::equals) ? "complete" : "waiting";
    }

    private static String begin(Map<String, Object> args) {
        if (on(args, "metadata_pending")) return "reuse_metadata";
        if (!on(args, "has_preparation")) return "submit_preparation";
        Object status = args.get("job_status");
        if ("queued".equals(status) || "running".equals(status)) return "wait";
        return "complete".equals(status) ? "start" : "error";
    }

    private static String nativeAttempt(Map<String, Object> args) {
        if (on(args, "cached")) return "checking";
        if (on(args, "magnet")) return "fetching_metadata";
        throw new IllegalArgumentException("Package has no magnet link");
    }

    private static boolean authorizeRollup(Map<String, Object> args) {
        if (on(args, "closing") || !Objects.equals(args.get("attempt"), args.get("expected"))) {
            throw new IllegalArgumentException("Local reconstruction attempt was superseded");
        }
        if (args.containsKey("job_status") && !"running".equals(args.get("job_status"))) {
            throw new IllegalArgumentException("Local reconstruction job was cancelled");
        }
        return true;
    }

    private static boolean matchesRollup(Map<String, Object> args) {
        if (!Objects.equals(args.get("hash"), args.get("expected"))) {
            throw new IllegalArgumentException("Catalog changed during local reconstruction");
        }
        return Objects.equals(args.get("recipe"), args.get("current_recipe"))
                && Objects.equals(args.get("sha256"), args.get("current_sha256"));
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

    @SuppressWarnings("unchecked")
    private static Map<String, Object> planView(Map<String, Object> args) {
        List<String> actions = (List<String>) args.get("actions");
        int offset = Math.min(actions.size(), ((Number) args.get("offset")).intValue());
        int limit = ((Number) args.get("limit")).intValue();
        int ready = 0, revision = 0, download = 0, noMagnet = 0;
        for (String action : actions) {
            switch (action) {
                case "ready" -> ready++;
                case "revision" -> {
                    revision++;
                    download++;
                }
                case "verify_or_download" -> download++;
                case "no_magnet" -> noMagnet++;
                default -> { }
            }
        }
        return Map.of("from", offset, "to", Math.min(actions.size(), offset + limit), "total", actions.size(),
                "ready", ready, "revision", revision, "to_download", download, "no_magnet", noMagnet);
    }

    private static Map<String, Object> runtimeTotals(Map<String, Object> args) {
        long download = 0, upload = 0, peers = 0;
        for (Map<String, Object> row : rows(args)) {
            download += ((Number) row.get("download_rate")).longValue();
            upload += ((Number) row.get("upload_rate")).longValue();
            peers += ((Number) row.get("peers")).longValue();
        }
        return Map.of("download_rate", download, "upload_rate", upload, "peer_connections", peers);
    }

    private static Map<String, Object> project(Map<String, Object> args) {
        Map<String, Object> paused = new HashMap<>();
        for (Map<String, Object> row : rows(args)) {
            if (WORK.contains(row.get("status"))) {
                paused.put((String) row.get("id"), Map.of("status", "paused", "reason", "manual_resume_required"));
            }
        }
        return paused;
    }

    private static Map<String, Object> observe(Map<String, Object> row, double timeout) {
        Map<String, Object> result = new HashMap<>();
        result.put("id", row.get("id"));
        boolean expired = ((Number) row.get("elapsed")).doubleValue() > timeout;
        int peers = ((Number) row.get("peers")).intValue();
        if (Boolean.TRUE.equals(row.get("metadata"))) {
            if (Boolean.TRUE.equals(row.get("accepted"))) {
                result.put("stage", "accepted");
                result.put("status", "checking");
            } else if (expired) {
                result.put("retry", peers == 0 ? "no_metadata_peers" : "metadata_timeout");
            } else {
                result.put("status", peers == 0 ? "waiting_metadata_peers" : "fetching_metadata");
                result.put("reason", peers == 0 ? "no_metadata_peers" : null);
                result.put("progress", 0);
            }
        } else if (Boolean.TRUE.equals(row.get("complete"))) {
            result.put("stage", "complete");
        } else if (expired) {
            result.put("retry", "no_available_peers_or_transfer_stalled");
        } else {
            String status = Boolean.TRUE.equals(row.get("checking")) ? "checking"
                    : peers == 0 ? "waiting_peers" : "downloading";
            result.put("status", status);
            result.put("reason", "waiting_peers".equals(status) ? "no_available_peers" : null);
            result.put("advance", ((Number) row.get("progress")).doubleValue() >
                    ((Number) row.get("previous_progress")).doubleValue()
                    || ((Number) row.get("rate")).longValue() > 0);
            result.put("receiving", Boolean.TRUE.equals(row.get("authorized")) && peers > 0
                    && Boolean.TRUE.equals(row.get("downloading"))
                    && (((Number) row.get("payload_rate")).longValue() > 0 ||
                    ((Number) row.get("downloaded")).longValue() > ((Number) row.get("previous_bytes")).longValue()));
        }
        return result;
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
