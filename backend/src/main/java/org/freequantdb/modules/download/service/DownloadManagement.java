package org.freequantdb.modules.download.service;

import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.download.dto.TaskCommand;
import org.freequantdb.modules.download.model.ResumeTransition;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import org.springframework.stereotype.Service;

@Service
public class DownloadManagement {
    private static final Set<String> ACTIVE = Set.of(
            "downloading", "checking", "waiting_peers", "fetching_metadata",
            "waiting_metadata_peers", "preparing");
    private static final Set<String> FINISHED = Set.of("complete", "failed", "cancelled");
    public static Set<String> activeStates() { return ACTIVE; }
    public static Set<String> finishedStates() { return FINISHED; }
    private static final List<String> WORK = Stream.concat(ACTIVE.stream(), Stream.of("queued", "retry_wait"))
            .sorted().toList();

    public static boolean permitsLocalVerification(Object status) {
        return status == null || "paused".equals(status) || FINISHED.contains(status);
    }

    public static List<String> workStates() { return WORK; }

    public static boolean needsAuthorization(Object status) { return WORK.contains(status); }

    public static boolean inProgress(Object status) {
        return WORK.contains(status) || "validating".equals(status) || "moving".equals(status);
    }

    public Object downloadsFailure(Map<String, Object> arguments) {
        return failure(arguments);
    }

    public record Transition(boolean authorize, String status) {}

    public Transition control(TaskCommand.Operation operation) {
        return switch (operation) {
            case pause -> new Transition(false, "paused");
            case cancel -> new Transition(false, "cancelled");
            case resume, retry -> new Transition(true, "queued");
        };
    }

    public ResumeTransition resumeTransition() {
        return new ResumeTransition(ACTIVE, "queued", "explicit_restart_resume");
    }

    public Object downloadsPlanView(Map<String, Object> arguments) {
        return planView(arguments);
    }

    public Object downloadsRuntimeTotals(Map<String, Object> arguments) {
        return runtimeTotals(arguments);
    }

    @SdkOperation("downloads.wait")
    public Object downloadsWait(Map<String, Object> arguments) {
        return waitStatus((List<?>) arguments.get("statuses"));
    }

    public Object downloadsBegin(Map<String, Object> arguments) {
        return begin(arguments);
    }

    private static boolean on(Map<String, Object> args, String name) {
        return Boolean.TRUE.equals(args.get(name));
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

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> rows(Map<String, Object> arguments) {
        return (List<Map<String, Object>>) arguments.get("rows");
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
            if (needsAuthorization(row.get("status"))) {
                paused.put((String) row.get("id"), Map.of("status", "paused", "reason", "manual_resume_required"));
            }
        }
        return paused;
    }

    public static Map<String, Object> observe(Map<String, Object> row, double timeout,
                                              double previousProgress, long previousBytes) {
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
            result.put("advance", ((Number) row.get("progress")).doubleValue() > previousProgress
                    || ((Number) row.get("rate")).longValue() > 0);
            result.put("receiving", Boolean.TRUE.equals(row.get("authorized")) && peers > 0
                    && Boolean.TRUE.equals(row.get("downloading"))
                    && (((Number) row.get("payload_rate")).longValue() > 0 ||
                    ((Number) row.get("downloaded")).longValue() > previousBytes));
        }
        return result;
    }

    private static Map<String, Object> failure(Map<String, Object> args) {
        boolean retry = Boolean.TRUE.equals(args.get("retry"))
                && ((Number) args.get("attempts")).intValue() <= ((Number) args.get("max_retries")).intValue();
        double nextRetry = ((Number) args.get("timestamp")).doubleValue()
                + ((Number) args.get("retry_interval")).doubleValue();
        return Map.of("retry", retry, "status", retry ? "retry_wait" : "failed", "next_retry", nextRetry);
    }
}
