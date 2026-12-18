package org.freequantdb.modules.seeding.service;

import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.catalog.service.ScopeBounds;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Authorize which verified identities may be offered and how a native session should restore them. */
@Service
public class SeedingManagement implements ManagementDomain {
    private static final int AUTO_RESTORE_BATCH = 256;
    private final ObjectMapper mapper;

    public SeedingManagement(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public Set<String> operations() {
        return Set.of("seeding.history", "seeding.select", "seeding.classify", "seeding.restore",
                "seeding.prepared", "seeding.state", "seeding.stop", "seeding.setup", "seeding.auto",
                "seeding.validate_scope", "seeding.native_state", "seeding.offline", "seeding.foreground");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "seeding.history" -> history(mapper.convertValue(args, History.class));
            case "seeding.select" -> select(mapper.convertValue(args, Selection.class));
            case "seeding.classify" -> classify(mapper.convertValue(args, Observations.class));
            case "seeding.restore" -> restore(mapper.convertValue(args, Restore.class));
            case "seeding.prepared" -> prepared(mapper.convertValue(args, Prepared.class));
            case "seeding.state" -> state(mapper.convertValue(args, State.class));
            case "seeding.stop" -> stop(mapper.convertValue(args, Stop.class));
            case "seeding.setup" -> setup(args);
            case "seeding.auto" -> auto(args);
            case "seeding.validate_scope" -> validateScope(args);
            case "seeding.native_state" -> nativeState(args);
            case "seeding.offline" -> offline(args);
            case "seeding.foreground" -> foreground(args);
            default -> throw new IllegalArgumentException("Unknown seeding operation");
        };
    }

    private record History(Set<String> active, Set<String> verified, Set<String> uploading, boolean keepOld) {}

    private record Stop(boolean scoped, boolean ownsSession, boolean automaticActivated) {}

    private static Map<String, Object> offline(Map<String, Object> args) {
        var view = new LinkedHashMap<String, Object>();
        view.put("provider", false);
        view.put("enabled", false);
        view.put("service_running", false);
        view.put("transfers", List.of());
        if (Boolean.TRUE.equals(args.get("stop"))) {
            view.put("settings_change", Map.of("provider", false, "auto_seed", false));
        } else {
            view.put("priority", Map.of("rules", args.getOrDefault("rules", List.of()), "effective", false,
                    "reason", "service_not_running"));
        }
        return view;
    }

    private static Object foreground(Map<String, Object> args) {
        if (Boolean.TRUE.equals(args.get("closed"))) {
            return Map.of("status", "stopped", "message", "本次前台做种已结束。");
        }
        return Boolean.TRUE.equals(args.get("enabled")) && args.get("parent") != null
                && args.get("parent").equals(args.get("owner"));
    }

    private static boolean auto(Map<String, Object> args) {
        return Boolean.TRUE.equals(args.get("auto_seed")) && !Boolean.TRUE.equals(args.get("enabled"))
                && !"preparing".equals(args.get("state"));
    }

    private static boolean validateScope(Map<String, Object> args) {
        if (!Boolean.TRUE.equals(args.get("registered")) && !Boolean.TRUE.equals(args.get("sparse"))) {
            throw new IllegalArgumentException("No verified local BT package for provider scope: " + args.get("scope"));
        }
        return true;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> setup(Map<String, Object> args) {
        Map<String, Object> options = (Map<String, Object>) args.get("options");
        if (Boolean.TRUE.equals(options.get("auto"))) {
            if (options.size() != 1) {
                throw new IllegalArgumentException("Automatic seeding uses the saved provider settings");
            }
            return Map.of("automatic", true);
        }
        Map<String, Object> current = (Map<String, Object>) args.get("current");
        Object scopes = options.getOrDefault("datasets", current.get("provider_scopes"));
        if (!(scopes instanceof List<?> names) || names.stream().anyMatch(scope -> !(scope instanceof String))) {
            throw new IllegalArgumentException("Provider datasets must be a list of market/asset/data_type/frequency names");
        }
        Object pid = options.get("parent_pid");
        if (pid != null && (!integer(pid) || ((Number) pid).doubleValue() <= 0)) {
            throw new IllegalArgumentException("Provider parent_pid must be a positive process ID");
        }
        Object upload = options.getOrDefault("upload_limit", current.get("upload_limit"));
        if (!integer(upload) || ((Number) upload).doubleValue() < 0) {
            throw new IllegalArgumentException("upload_limit must be a nonnegative integer");
        }
        Object retain = options.getOrDefault("seed_old_versions", current.get("seed_old_versions"));
        if (!(retain instanceof Boolean)) {
            throw new IllegalArgumentException("seed_old_versions must be boolean");
        }
        Map<String, Object> dates = new HashMap<>();
        dates.put("start_date", options.getOrDefault("start_date", current.get("provider_start")));
        dates.put("end_date", options.getOrDefault("end_date", current.get("provider_end")));
        ScopeBounds.Bounds range;
        try {
            range = ScopeBounds.resolve(dates);
        } catch (IllegalArgumentException error) {
            if ("start_date must not exceed end_date".equals(error.getMessage())) {
                throw new IllegalArgumentException("Provider start_date must not exceed end_date");
            }
            throw error;
        }
        Map<String, Object> settings = new LinkedHashMap<>();
        settings.put("provider_scopes", scopes);
        settings.put("provider_start", range.first());
        settings.put("provider_end", range.last());
        settings.put("upload_limit", upload);
        settings.put("seed_old_versions", retain);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("automatic", false);
        result.put("settings", settings);
        result.put("parent_pid", pid);
        return result;
    }

    private static boolean integer(Object value) {
        return value instanceof Integer || value instanceof Long || value instanceof java.math.BigInteger;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> nativeState(Map<String, Object> args) {
        Map<String, Object> result = new LinkedHashMap<>((Map<String, Object>) args.get("state"));
        Number eligible = (Number) args.get("eligible");
        if (Boolean.TRUE.equals(args.get("enabled"))) {
            if (eligible == null) {
                result.put("status", "checking");
                result.put("message", "正在检查本地数据，请稍候。");
                result.put("eligible", null);
                return result;
            }
            Map<String, Object> observed = (Map<String, Object>) args.get("observed");
            List<Map<String, Object>> issues = (List<Map<String, Object>>) args.get("issues");
            Set<String> reasons = new HashSet<>();
            for (Map<String, Object> issue : issues) reasons.add((String) issue.get("reason"));
            State nativeStatus = new State(eligible.intValue(),
                    Boolean.TRUE.equals(observed.get("uploading")), Boolean.TRUE.equals(observed.get("connected")),
                    Boolean.TRUE.equals(observed.get("seeding")), reasons);
            result.putAll(state(nativeStatus));
        } else if (!(Boolean.TRUE.equals(args.get("auto_activated")) && "stopped".equals(result.get("status")))) {
            return result;
        }
        result.put("eligible", eligible);
        result.put("issues", args.get("issues"));
        return result;
    }

    private static String stop(Stop input) {
        if (!input.scoped()) return "disable_auto";
        if (!input.ownsSession()) return "ignore";
        return input.automaticActivated() ? "resume_auto" : "stop_provider";
    }

    private static Set<String> history(History input) {
        Set<String> old = new HashSet<>(input.verified());
        old.removeAll(input.active());
        // When old versions are disabled an already established upload may finish on its immutable copy.
        if (!input.keepOld()) old.retainAll(input.uploading());
        return old;
    }

    private record Candidate(String id, String scope, String first, String last) {}
    private record Selection(Set<String> scopes, String start, String end, List<Candidate> entries) {}

    public static boolean selected(Map<String, Object> entry, Map<?, ?> settings) {
        var scopes = (List<?>) settings.get("provider_scopes");
        return included(entry.get("dataset") + "/" + entry.get("frequency"), (String) entry.get("start_date"),
                (String) entry.get("end_date"), scopes, (String) settings.get("provider_start"), (String) settings.get("provider_end"));
    }

    private static boolean included(String scope, String first, String last, java.util.Collection<?> scopes, String start, String end) {
        return (scopes.isEmpty() || scopes.contains(scope)) && (first == null || start == null || first.compareTo(start) >= 0)
                && (last == null || end == null || last.compareTo(end) <= 0);
    }

    private static List<String> select(Selection input) {
        List<String> selected = new ArrayList<>();
        for (Candidate p : input.entries()) {
            if (included(p.scope(), p.first(), p.last(), input.scopes(), input.start(), input.end())) selected.add(p.id());
        }
        return selected;
    }

    private record Evidence(long size, long mtime) {}
    private record FileStamp(boolean regular, long size, long mtime, String device, String inode) {}
    private record Observation(String id, String error, Evidence verified, List<FileStamp> files,
                               boolean metadata, boolean nativeError) {}
    private record Observations(List<Observation> entries) {}

    private static Map<String, String> classify(Observations input) {
        Map<String, String> rejected = new HashMap<>();
        for (Observation p : input.entries()) {
            String reason = rejection(p);
            if (reason != null) rejected.put(p.id(), reason);
        }
        return rejected;
    }

    private static String rejection(Observation p) {
        if (p.error() != null) return p.error();
        if (p.files().isEmpty() || p.verified() == null) return "local_file_changed_or_unverified";
        FileStamp immutable = p.files().get(0);
        for (FileStamp file : p.files()) {
            if (!file.regular() || file.size() != p.verified().size() || file.mtime() != p.verified().mtime()
                    || (file.device().equals(immutable.device()) && !file.inode().equals(immutable.inode()))) {
                return "local_file_changed_or_unverified";
            }
        }
        if (!p.metadata()) return "missing_torrent_metadata";
        return p.nativeError() ? "data_invalid" : null;
    }

    public static int restoreLimit(boolean automatic, int available) {
        return automatic ? Math.min(available, AUTO_RESTORE_BATCH) : available;
    }

    private record Restore(int available, boolean automatic) {}

    private static Map<String, Object> restore(Restore input) {
        int count = restoreLimit(input.automatic(), input.available());
        return Map.of("count", count, "pending", count < input.available());
    }

    private record Prepared(Set<String> ready, Set<String> active, boolean keepOld, Set<String> reasons) {}

    private record State(int eligible, boolean uploading, boolean connected, boolean seeding, Set<String> reasons) {}

    private static Map<String, Object> state(State input) {
        int n = input.eligible();
        if (input.uploading()) return Map.of("status", "sharing", "message", "正在上传，可提供 " + n + " 个数据包。");
        if (input.connected()) return Map.of("status", "ready", "message", "可提供 " + n + " 个数据包，已连接，等待数据请求。");
        if (input.seeding()) return Map.of("status", "waiting_peers", "message", "已开启做种，可提供 " + n + " 个数据包，等待连接。");
        if (n > 0) return Map.of("status", "checking", "message", "正在检查本地数据，请稍候。");
        if (input.reasons().contains("published_but_local_missing")) {
            return Map.of("status", "missing_files", "message", "暂无可共享的本地数据。");
        }
        if (input.reasons().contains("missing_torrent_metadata")) {
            return Map.of("status", "pending_metadata", "message", "缺少原始种子元数据，暂时无法做种。");
        }
        if (!input.reasons().isEmpty()) return Map.of("status", "invalid_data", "message", "本地文件有异常，暂时无法做种。");
        return Map.of("status", "no_data", "message", "暂无可做种数据。");
    }

    private static Map<String, Object> prepared(Prepared input) {
        Set<String> eligible = new HashSet<>(input.ready());
        if (!input.keepOld()) eligible.retainAll(input.active());
        int n = eligible.size();
        if (n > 0) return Map.of("eligible", n, "status", "waiting_peers", "message", "已开启做种，可提供 " + n + " 个数据包，等待连接。");
        if (input.reasons().contains("published_but_local_missing")) {
            return Map.of("eligible", 0, "status", "missing_files", "message", "暂无可共享的本地数据。");
        }
        if (input.reasons().stream().anyMatch(Set.of("data_invalid", "invalid_torrent_metadata", "file_changed_during_check")::contains)) {
            return Map.of("eligible", 0, "status", "invalid_data", "message", "本地数据未通过校验，无法开始做种。");
        }
        if (!input.reasons().isEmpty()) {
            return Map.of("eligible", 0, "status", "pending_metadata", "message", "本地数据缺少必要元数据，暂时无法做种。");
        }
        return Map.of("eligible", 0, "status", "no_data", "message", "暂无可提供的本地数据。");
    }
}
