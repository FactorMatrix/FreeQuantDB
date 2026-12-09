package org.freequantdb.core.management;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Authorize which verified identities may be offered and how a native session should restore them. */
@Service
public class SeedingManagement implements ManagementDomain {
    private final ObjectMapper mapper;

    public SeedingManagement(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public Set<String> operations() {
        return Set.of("seeding.history", "seeding.select", "seeding.classify", "seeding.restore",
                "seeding.prepared", "seeding.state", "seeding.stop");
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
            default -> throw new IllegalArgumentException("Unknown seeding operation");
        };
    }

    private record History(Set<String> active, Set<String> verified, Set<String> uploading, boolean keepOld) {}

    private record Stop(boolean scoped, boolean ownsSession, boolean automaticActivated) {}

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

    private static List<String> select(Selection input) {
        List<String> selected = new ArrayList<>();
        for (Candidate p : input.entries()) {
            if (!input.scopes().isEmpty() && !input.scopes().contains(p.scope())) continue;
            if (p.first() != null && input.start() != null && p.first().compareTo(input.start()) < 0) continue;
            if (p.last() != null && input.end() != null && p.last().compareTo(input.end()) > 0) continue;
            selected.add(p.id());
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

    private record Restore(List<String> wanted, Set<String> unavailable, boolean automatic, int batchSize) {}

    private static Map<String, Object> restore(Restore input) {
        List<String> next = new ArrayList<>();
        for (String id : input.wanted()) {
            if (input.unavailable().contains(id)) continue;
            if (input.automatic() && next.size() >= input.batchSize()) {
                return Map.of("add", next, "pending", true);
            }
            next.add(id);
        }
        return Map.of("add", next, "pending", false);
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
