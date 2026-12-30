package org.freequantdb.modules.transfer.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.torrent.TorrentSession;
import org.freequantdb.infrastructure.torrent.TorrentSessions;
import org.freequantdb.modules.storage.service.SnapshotFiles;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.modules.jobs.JobScheduler;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.download.dto.TaskCommand;
import org.freequantdb.modules.download.api.DownloadTaskApi;
import org.freequantdb.modules.download.service.DownloadManagement;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Drives native metadata admission and persists one coherent batch of download progress. */
@Service
public class TransferWorker {
    private final TorrentSessions sessions;
    private final DownloadTaskApi storage;

    private final DownloadManagement downloads;
    private final JobScheduler jobs;
    private final AsyncOperations io;
    private final SnapshotFiles snapshots;
    private final RedundantArchiveCleanup redundantCleanup;

    public TransferWorker(TorrentSessions sessions, DownloadTaskApi storage, DownloadManagement downloads,
                          JobScheduler jobs, AsyncOperations io, SnapshotFiles snapshots,
                          RedundantArchiveCleanup redundantCleanup) {
        this.sessions = sessions;
        this.storage = storage;
        this.downloads = downloads;
        this.jobs = jobs;
        this.io = io;
        this.snapshots = snapshots;
        this.redundantCleanup = redundantCleanup;
    }

    @SdkOperation("downloads.selected_states")
    public Object selectedStates(Map<String, Object> args) {
        String id = (String) args.get("session");
        if (!(args.get("ids") instanceof List<?> ids) || !ids.stream().allMatch(String.class::isInstance))
            throw new IllegalArgumentException("Expected a list of transfer task IDs");
        if (ids.isEmpty()) return List.of();
        // Finish SQLite I/O before taking the session lock. Preserve caller order and duplicates.
        var rows = (List<?>)storage.taskByIds(Map.of("path",args.get("path"),"ids",ids));
        var records = new HashMap<Object,Object>();
        for (Object row : rows) records.put(((Map<?,?>)row).get("id"),row);
        if (!records.keySet().containsAll(ids))
            throw new IllegalArgumentException("Selected transfer task no longer exists");
        var view = new HashMap<>(args);
        view.put("tasks",ids.stream().map(records::get).toList());
        return id == null ? taskViews(null,view) : sessions.withSession(id, session -> taskViews(session,view));
    }

    public CompletableFuture<Map<String, Object>> advanceSession(Map<String, Object> args) {
        String id = (String) args.get("session");
        var progress = sessions.withSession(id, session -> observe(session,args));
        if (((List<?>)progress.get("failures")).isEmpty() && ((List<?>)progress.get("completed")).isEmpty()) {
            return CompletableFuture.completedFuture(progress);
        }
        var root = new WorkerRoot(Path.of((String)args.get("root")));
        root.requireDatabase(Path.of((String)args.get("path")));
        return io.settle(() -> settle(id,root,args,progress));
    }

    public Object downloadsTaskViews(Map<String, Object> args) {
        String id = (String) args.get("session");
        return id == null ? taskViews(null, args) : sessions.withSession(id, session -> taskViews(session, args));
    }

    public Object downloadsFailAttempt(Map<String, Object> args) {
        String id = (String) args.get("session");
        return id == null ? failAttempt(null, args) : sessions.withSession(id, session -> failAttempt(session, args));
    }

    public record ControlResult(boolean authorize, Map<String, Object> task) {}

    public ControlResult control(String database, String sessionId, String taskId,
                                 TaskCommand.Operation operation, boolean authorized) {
        var change = downloads.control(operation);
        return sessionId == null ? controlAttempt(null, database, taskId, change, authorized)
                : sessions.withSession(sessionId, session -> controlAttempt(session, database, taskId, change, authorized));
    }

    @SdkOperation("downloads.run_queue")
    public Object downloadsRunQueue(Map<String, Object> args) {
        String id = (String) args.get("session");
        return id == null ? runQueue(null, args) : sessions.withSession(id, session -> runQueue(session, args));
    }

    /** Run file acceptance outside the native session lock. Return only changes to adapter handles. */
    @SuppressWarnings("unchecked")
    private Map<String,Object> settle(String session, WorkerRoot root, Map<String,Object> args,
                                      Map<String,Object> progress) {
        var failed = new ArrayList<Map<String,Object>>();
        var installed = new ArrayList<Map<String,Object>>();
        var issues = new ArrayList<>((List<Map<String,Object>>)progress.get("failures"));
        for (var item : (List<Map<String,Object>>)progress.get("completed")) {
            root.checked();
            var attempt = new HashMap<>(args);
            attempt.put("id",item.get("id"));
            try {
                var result = new LinkedHashMap<>(finishAttempt(session,root,attempt));
                result.put("id",item.get("id"));
                installed.add(result);
            } catch (RuntimeException error) {
                root.checked();
                issues.add(Map.of("id",item.get("id"),"reason","validation_or_storage_failed: " + error.getMessage(),
                        "retry",false));
            }
        }
        for (var issue : issues) {
            root.checked();
            var failure = new HashMap<>(issue);
            failure.put("path",args.get("path"));
            failure.put("timestamp",System.currentTimeMillis()/1000.0);
            failure.put("max_retries",args.get("max_retries"));
            failure.put("retry_interval",args.get("retry_interval"));
            var result = new LinkedHashMap<>(sessions.withSession(session, nativeSession -> failAttempt(nativeSession,failure)));
            result.put("id",issue.get("id"));
            result.put("reason",issue.get("reason"));
            failed.add(result);
        }
        return Map.of("accepted",progress.get("accepted"),
                "completed",installed,"failures",failed);
    }

    private record FlushedFile(Path path, long size) {}

    @SuppressWarnings("unchecked")
    private Map<String, Object> finishAttempt(String sessionId, WorkerRoot guard, Map<String, Object> args) {
        String id = (String) args.get("id");
        var task = stored(args, id);
        if (task == null) throw new IllegalArgumentException("Selected transfer task no longer exists");
        var entry = (Map<String, Object>) ((Map<?, ?>) task.get("body")).get("entry");
        Path root = guard.checked();
        var manifest = manifest(id, entry);
        var flushed = sessions.withSession(sessionId, session -> {
            if (!session.rootedAt(root)) throw new IllegalArgumentException("Unknown BitTorrent session");
            try {
                return new FlushedFile(session.completedFile(manifest), session.validateCompleted(manifest));
            } catch (IOException error) {
                throw new IllegalArgumentException("Completed torrent storage unavailable", error);
            }
        });
        try {
            var installed = snapshots.acceptDownload(root, entry, flushed.path(), flushed.size());
            boolean share = Boolean.TRUE.equals(args.get("enabled"))
                    && SeedingManagement.selected(installed, (Map<?, ?>) args.get("settings"));
            var result = sessions.withSession(sessionId, session -> {
                session.clearAttempt(id);
                if (share) {
                    try {
                        session.promote(id, flushed.path(), SnapshotFiles.immutable(root, installed));
                        return Map.<String, Object>of("promoted", true);
                    } catch (IOException | RuntimeException error) {
                        java.util.logging.Logger.getLogger(TransferWorker.class.getName()).log(java.util.logging.Level.WARNING,
                                "Could not promote completed torrent " + id, error);
                    }
                }
                try {
                    session.remove(id, TorrentSession.ResumeMode.DISCARD);
                    java.nio.file.Files.deleteIfExists(flushed.path());
                    return Map.<String, Object>of("promoted", false);
                } catch (IOException | RuntimeException error) {
                    return Map.<String, Object>of("promoted", false, "cleanup_error", String.valueOf(error.getMessage()));
                }
            });
            guard.checked();
            try {
                redundantCleanup.cleanupCoveredChildren(root, sessionId, installed);
            } catch (RuntimeException error) {
                java.util.logging.Logger.getLogger(TransferWorker.class.getName()).log(java.util.logging.Level.WARNING,
                        "Could not clean redundant child archives for " + id, error);
            }
            completeAttempt(Map.of("path", args.get("path"), "id", id, "details", Map.of()));
            return result;
        } catch (IOException error) {
            throw new IllegalArgumentException("Cannot install native-complete file: " + error.getMessage(), error);
        }
    }

    private boolean verifySeed(TorrentSession session, Map<String, Object> args) {
        var entry = (Map<?, ?>) args.get("entry");
        String id = (String) entry.get("info_hash");
        var task = stored(args, id);
        if (task != null && !DownloadManagement.permitsLocalVerification(task.get("status")))
            throw new IllegalArgumentException("Pause or cancel the active download before publishing the same content");
        try {
            session.verifySeed(manifest(id, entry));
            return true;
        } catch (IOException error) {
            throw new IllegalArgumentException("Seed verification could not start: " + error.getMessage(), error);
        }
    }

    private Map<String, Object> awaitSeed(String session, String id) {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(60);
        try {
            while (System.nanoTime() < deadline) {
                if (sessions.withSession(session, nativeSession -> nativeSession.seedVerified(id))) return Map.of("verified", true);
                Thread.sleep(50);
            }
            throw new IllegalArgumentException("Local libtorrent seed verification timed out; catalog not published");
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalArgumentException("Seed verification interrupted", error);
        } finally {
            sessions.withSession(session, nativeSession -> { nativeSession.finishSeedVerification(id); return true; });
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> runQueue(TorrentSession session, Map<String, Object> args) {
        var query = new HashMap<String, Object>(args);
        query.put("pending", List.copyOf(session.metadataLookups()));
        var page = (Map<String, Object>) storage.taskQueue(query);
        if (Boolean.TRUE.equals(page.get("need_authorization"))) return page;
        int slots = ((Number) page.get("slots")).intValue();
        var outcomes = new ArrayList<Map<String, Object>>();
        var waiting = new ArrayList<String>();
        while (true) {
            for (var action : (List<Map<String, Object>>) page.get("actions")) {
                String id = (String) action.get("id"), state = (String) action.get("status");
                if ("preparing".equals(state) || "queued".equals(state) && slots > 0) {
                    var task = stored(args, id);
                    if (task == null || !state.equals(task.get("status"))) continue;
                    var attempt = new HashMap<String, Object>();
                    attempt.put("path", args.get("path"));
                    attempt.put("scheduler", args.get("scheduler"));
                    attempt.put("task", task);
                    try {
                        var update = new LinkedHashMap<>(startAttempt(session, attempt));
                        if (!"wait".equals(update.get("action"))) {
                            update.put("id", id);
                            outcomes.add(update);
                        }
                        if ("queued".equals(state)) slots--;
                    } catch (RuntimeException error) {
                        var failure = new HashMap<>(args);
                        failure.put("id", id);
                        failure.put("reason", String.valueOf(error.getMessage()));
                        failure.put("retry", false);
                        failAttempt(session, failure);
                        outcomes.add(Map.of("id", id, "action", "failed"));
                    }
                } else if (Boolean.TRUE.equals(action.get("pending"))) waiting.add(id);
            }
            if (!page.containsKey("cursor") || slots == 0 && !Boolean.TRUE.equals(page.get("tail_required"))) break;
            page = (Map<String, Object>) storage.taskQueuePage(Map.of("path", args.get("path"),
                    "owner", args.get("owner"), "generation", page.get("generation"), "cursor", page.get("cursor"),
                    "slots", slots));
        }
        for (int index = slots; index < waiting.size(); index++) {
            String id = waiting.get(index);
            session.remove(id);
            outcomes.add(Map.of("id", id, "action", "yield"));
        }
        return Map.of("changes", outcomes);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> stored(Map<String, Object> args, String id) {
        return (Map<String, Object>) storage.taskGet(Map.of("path", args.get("path"), "id", id));
    }

    private void update(Map<String, Object> args, String id, Map<String, Object> values) {
        storage.taskSet(Map.of("path", args.get("path"), "id", id, "values", values));
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> startAttempt(TorrentSession session, Map<String, Object> args) {
        var task = (Map<String, Object>) args.get("task");
        String id = (String) task.get("id"), scheduler = (String) args.get("scheduler");
        var body = (Map<String, Object>) task.get("body");
        boolean pending = session.valid(id) && session.pending(id);
        String preparation = session.preparation(id);
        var job = !pending && preparation != null ? jobs.get(scheduler, preparation) : Map.of();
        var facts = new HashMap<String, Object>();
        facts.put("metadata_pending", pending);
        facts.put("has_preparation", preparation != null);
        facts.put("job_status", job.get("status"));
        var decision = (String) downloads.downloadsBegin(facts);
        var values = new LinkedHashMap<String, Object>();
        values.put("reason", null);
        if (decision.equals("wait")) return Map.of("action", "wait");
        if (decision.equals("error")) {
            throw new IllegalArgumentException(job.get("error") == null ? "Transfer preparation cancelled" : (String) job.get("error"));
        }
        if (decision.equals("submit_preparation")) {
            var submitted = jobs.submit(scheduler, JobScheduler.Kind.transfer_prepare, body);
            values.put("status", "preparing");
            update(args, id, values);
            session.preparing(id,(String)submitted.get("job_id"));
            return Map.of("action", "preparing");
        }
        if (!pending) {
            var entry = (Map<?, ?>) body.get("entry");
            if (!id.equals(entry.get("info_hash"))) throw new IllegalArgumentException("Task and torrent identities differ");
            try {
                var manifest = manifest(id, entry);
                session.startDownload(manifest);
                pending = session.pending(id);
            } catch (IOException error) {
                throw new IllegalArgumentException("BitTorrent storage operation failed: " + error.getMessage(), error);
            }
        }
        values.put("status", pending ? "fetching_metadata" : "checking");
        values.put("attempts", ((Number) task.get("attempts")).intValue() + 1);
        update(args, id, values);
        session.advanced(id);
        return Map.of("action", decision.equals("reuse_metadata") ? "reuse" : "start", "metadata", pending);
    }

    private static TorrentSession.Manifest manifest(String id, Map<?, ?> entry) {
        String scope = entry.get("scope") instanceof String s && !s.isEmpty() ? s : null;
        return new TorrentSession.Manifest(id, Path.of((String) entry.get("file")).getFileName().toString(),
                entry.get("size") instanceof Number size ? size.longValue() : null, (String) entry.get("magnet"), scope);
    }

    private Map<String, Object> failAttempt(TorrentSession session, Map<String, Object> args) {
        String id = (String) args.get("id");
        var task = stored(args, id);
        if (task == null) {
            session.remove(id);
            return Map.of("removed", true, "finished", false);
        }
        var decision = (Map<?, ?>) downloads.downloadsFailure(Map.of("retry", args.get("retry"),
                "attempts", task.get("attempts"), "max_retries", args.get("max_retries"), "timestamp", args.get("timestamp"),
                "retry_interval", args.get("retry_interval")));
        boolean finished = !Boolean.TRUE.equals(decision.get("retry"));
        boolean remove = finished || !session.valid(id) || !session.pending(id);
        if (remove) session.remove(id);
        update(args, id, Map.of("status", decision.get("status"), "reason", args.get("reason"), "next_retry", decision.get("next_retry")));
        return Map.of("removed", remove, "finished", finished);
    }

    private ControlResult controlAttempt(TorrentSession session, String database, String id,
                                         DownloadManagement.Transition decision, boolean authorized) {
        Map<String, Object> args = Map.of("path", database);
        if (stored(args, id) == null) throw new IllegalArgumentException("Unknown task");
        var values = new LinkedHashMap<String, Object>();
        values.put("status", decision.status());
        if (decision.authorize()) {
            if (!authorized) storage.resume(database, List.of(id), downloads.resumeTransition());
            values.put("reason", null);
            values.put("attempts", 0);
        }
        if (session != null) {
            if ("paused".equals(decision.status())) session.pause(id);
            else session.remove(id);
        }
        update(args, id, values);
        return new ControlResult(decision.authorize(), stored(args, id));
    }

    @SuppressWarnings("unchecked")
    private boolean completeAttempt(Map<String, Object> args) {
        String id = (String) args.get("id");
        var task = stored(args, id);
        var metrics = new HashMap<>((Map<String, Object>) task.get("metrics"));
        metrics.put("bt_pieces_verified", true);
        metrics.putAll((Map<String, Object>) args.get("details"));
        metrics.putIfAbsent("downloaded", 0);
        var fields = new HashMap<String, Object>();
        fields.put("reason", null);
        fields.put("status", "complete");
        fields.put("metrics", metrics);
        fields.put("progress", 1);
        update(args, id, fields);
        return true;
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> taskViews(TorrentSession session, Map<String, Object> args) {
        var tasks = (List<Map<String, Object>>) args.get("tasks");
        var authorized = new HashSet<>((List<?>) args.get("authorized"));
        var complete = tasks.stream().filter(task -> "complete".equals(task.get("status"))).map(task -> task.get("id")).toList();
        var live = session == null || complete.isEmpty() ? Map.of() : session.statuses(complete);
        var views = new ArrayList<Map<String, Object>>(tasks.size());
        for (var task : tasks) {
            String identity = (String) task.get("id");
            var view = new LinkedHashMap<>(task);
            if (!authorized.contains(identity) && DownloadManagement.needsAuthorization(task.get("status"))) {
                view.put("status", "paused");
                view.put("reason", "manual_resume_required");
            }
            var metrics = new LinkedHashMap<>((Map<String, Object>) task.getOrDefault("metrics", Map.of()));
            if (session == null || !session.valid(identity)) {
                metrics.putAll(Map.of("peers", 0, "download_rate", 0, "upload_rate", 0, "seeding", false));
            } else if (live.get(identity) instanceof Map<?, ?> state) {
                long previous = ((Number) metrics.getOrDefault("downloaded", 0)).longValue();
                metrics.putAll(metrics(session, identity, state));
                metrics.put("downloaded", Math.max(previous, ((Number) metrics.get("downloaded")).longValue()));
            }
            view.put("metrics", metrics);
            views.add(view);
        }
        return views;
    }

    private Map<String, Object> observe(TorrentSession session, Map<String, Object> args) {
        var states = session.downloadStatuses(new HashSet<>((List<?>) args.get("verifying")));
        var ready = metadataReady(session, states, args.get("path"));
        var allowed = new HashSet<>((List<?>) args.get("authorized"));
        long now = System.nanoTime();
        var rows = new ArrayList<Map<String, Object>>();
        var failures = new ArrayList<Map<String, Object>>();
        var accepted = new HashMap<String, Object>();
        for (var entry : states.entrySet()) {
            String id = entry.getKey();
            var state = entry.getValue();
            boolean metadata = session.pending(id);
            if (ready.containsKey(id)) {
                try {
                    if (session.acceptMetadata(ready.get(id))) accepted.put(id, session.metadataAudit(id));
                } catch (RuntimeException | IOException error) {
                    failures.add(Map.of("id", id, "reason", "metadata_invalid: " + error.getMessage(), "retry", false));
                    continue;
                }
            }
            double elapsed = session.elapsed(id,now);
            Object nativeState = state.get("state");
            rows.add(Map.ofEntries(
                    Map.entry("id", id), Map.entry("metadata", metadata), Map.entry("accepted", accepted.containsKey(id)),
                    Map.entry("complete", state.get("is_seeding")), Map.entry("elapsed", elapsed),
                    Map.entry("peers", state.get("num_peers")),
                    Map.entry("checking", "CHECKING_FILES".equals(nativeState) || "CHECKING_RESUME_DATA".equals(nativeState)),
                    Map.entry("downloading", "DOWNLOADING".equals(nativeState)), Map.entry("authorized", allowed.contains(id)),
                    Map.entry("progress", state.get("progress")), Map.entry("metrics", metrics(session, id, state)),
                    Map.entry("rate", state.get("download_rate")), Map.entry("payload_rate", state.get("download_payload_rate")),
                    Map.entry("downloaded", state.get("total_payload_download"))));
        }
        var receiving = new ArrayList<String>();
        var completed = new ArrayList<Map<String, Object>>();
        if (!rows.isEmpty()) {
            var argsForStorage = Map.of("path", args.get("path"), "peer_timeout", args.get("peer_timeout"), "rows", (Object) rows);
            var decisions = (List<?>) storage.taskObserve(argsForStorage);
            for (Object value : decisions) {
                var decision = (Map<?, ?>) value;
                String id = (String) decision.get("id");
                if (decision.get("retry") instanceof String reason) failures.add(Map.of("id", id, "reason", reason, "retry", true));
                else if ("complete".equals(decision.get("stage"))) {
                    try {
                        if (session.flushed(id)) completed.add(Map.of("id", id));
                    } catch (RuntimeException error) {
                        failures.add(Map.of("id", id, "reason", "validation_or_storage_failed: " + error.getMessage(), "retry", false));
                    }
                } else if ("accepted".equals(decision.get("stage")) || Boolean.TRUE.equals(decision.get("advance"))) session.advanced(id);
                if (Boolean.TRUE.equals(decision.get("receiving"))) receiving.add(id);
            }
        }
        var settings = (Map<?,?>)args.get("settings");
        session.receiving(receiving,((Number)settings.get("upload_limit")).intValue());
        return Map.of("accepted", accepted, "failures", failures, "completed", completed);
    }

    private Map<String, TorrentSession.Manifest> metadataReady(TorrentSession session,
            Map<String, Map<String, Object>> states, Object database) {
        var ids = states.entrySet().stream().filter(row -> session.pending(row.getKey()) && Boolean.TRUE.equals(row.getValue().get("has_metadata")))
                .map(Map.Entry::getKey).toList();
        if (ids.isEmpty()) return Map.of();
        var tasks = (List<?>) storage.taskByIds(Map.of("path", database, "ids", ids));
        var manifests = new HashMap<String, TorrentSession.Manifest>();
        for (Object item : tasks) {
            var task = (Map<?, ?>) item;
            if (!DownloadManagement.activeStates().contains(task.get("status"))) continue;
            var entry = (Map<?, ?>) ((Map<?, ?>) task.get("body")).get("entry");
            String id = (String) task.get("id");
            manifests.put(id, manifest(id, entry));
        }
        return manifests;
    }

    private static Map<String, Object> metrics(TorrentSession session, String id, Map<?, ?> state) {
        var result = new HashMap<>(session.metadataAudit(id));
        result.put("peers", state.get("num_peers"));
        result.put("download_rate", state.get("download_rate"));
        result.put("upload_rate", state.get("upload_rate"));
        result.put("uploaded", maximum(state, "all_time_upload", "total_payload_upload"));
        result.put("downloaded", maximum(state, "all_time_download", "total_payload_download"));
        result.put("seeding", state.get("is_seeding"));
        result.put("save_path", state.get("save_path"));
        return result;
    }

    private static long maximum(Map<?, ?> values, String first, String second) {
        return Math.max(((Number) values.get(first)).longValue(), ((Number) values.get(second)).longValue());
    }
}
