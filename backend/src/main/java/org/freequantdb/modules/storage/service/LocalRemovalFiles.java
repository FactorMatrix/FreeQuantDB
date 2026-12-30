package org.freequantdb.modules.storage.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.execution.ExecutionConfig;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.modules.storage.repository.LocalRemovalStorage;
import org.springframework.stereotype.Service;

/**
 * Stage exact package names, commit inventory visibility in SQLite on the main service, then
 * unlink recoverably.
 *
 * <p>All data-directory file operations ({@code data/}, {@code .state/history/},
 * {@code .state/staging/}) execute through {@link ExecutionRouter} via the unified
 * {@code storage.remove_batch} handler (local or remote data host), while {@code .state/state/}
 * ({@code index.sqlite3}, {@code *.fastresume}) and {@code .state/commits/} remain on the main
 * service.
 */
@Service
public class LocalRemovalFiles {
    private static final Pattern JOURNAL = Pattern.compile("local-delete-([a-f0-9]{32})\\.json");
    private final LocalRemovalStorage storage;
    private final AsyncOperations jobs;
    private final ObjectMapper mapper;
    private final ExecutionRouter router;

    public LocalRemovalFiles(
            LocalRemovalStorage storage,
            AsyncOperations jobs,
            ObjectMapper mapper,
            ExecutionRouter router) {
        this.storage = storage;
        this.jobs = jobs;
        this.mapper = mapper;
        this.router = router;
    }

    @SdkOperation("removal.observe")
    public CompletableFuture<Map<String, Object>> removalObserve(Map<String, Object> args) {
        return files(args, root -> Map.of("groups", observeGroups(root, (List<?>) args.get("groups"), null)));
    }

    @SdkOperation("removal.execute")
    public CompletableFuture<Map<String, Object>> removalExecute(Map<String, Object> args) {
        return files(args, root -> Map.of("cleaned", remove(root, null, args)));
    }

    @FunctionalInterface
    private interface Action { Map<String, Object> apply(Path root) throws IOException; }

    private CompletableFuture<Map<String, Object>> files(Map<String, Object> args, Action action) {
        Path root = Path.of((String) args.get("root")).toAbsolutePath().normalize();
        return jobs.submit(() -> {
            try {
                return action.apply(root);
            } catch (AccessDeniedException error) {
                throw new IllegalArgumentException("本地文件正在被占用，请关闭正在读取它的程序后重试。", error);
            } catch (IOException error) {
                throw new IllegalArgumentException("本地文件操作失败：" + error.getMessage(), error);
            }
        });
    }

    /** Batch-observe candidate paths across multiple groups in ONE data-side call. */
    @SuppressWarnings("unchecked")
    public List<Map<String, List<Number>>> observeGroups(Path root, List<?> requested, ExecutionConfig exec)
            throws IOException {
        var allPaths = new ArrayList<String>();
        var seen = new java.util.LinkedHashSet<String>();
        for (Object group : requested) {
            for (Object name : (List<?>) group) {
                if (name instanceof String rel && seen.add(rel)) allPaths.add(rel);
            }
        }
        Map<String, List<Number>> observedAll = observeBatch(root, allPaths, null, null, null, exec).observed();
        var groups = new ArrayList<Map<String, List<Number>>>(requested.size());
        for (Object group : requested) {
            var map = new LinkedHashMap<String, List<Number>>();
            for (Object name : (List<?>) group) {
                String rel = (String) name;
                var stamp = observedAll.get(rel);
                if (stamp != null) map.put(rel, stamp);
            }
            groups.add(map);
        }
        return groups;
    }

    public record ObserveBatchResult(
            Map<String, List<Number>> observed,
            boolean parentOk,
            List<String> orphanChildren) {}

    /**
     * Batch-observe data-side file stamps, optional parent archive integrity, and optional orphan
     * disk child scan in ONE unified data-side call (zero per-file SMB stats).
     */
    @SuppressWarnings("unchecked")
    public ObserveBatchResult observeBatch(
            Path root,
            List<String> paths,
            Map<String, Object> parentCheck,
            String orphanScope,
            String orphanParentPeriod,
            ExecutionConfig exec) throws IOException {
        var payload = new LinkedHashMap<String, Object>();
        payload.put("action", "observe");
        payload.put("paths", paths == null ? List.of() : paths);
        if (parentCheck != null) payload.put("parent_check", parentCheck);
        if (orphanScope != null && orphanParentPeriod != null) {
            payload.put("orphan_scope", orphanScope);
            payload.put("orphan_parent_period", orphanParentPeriod);
        }
        Map<String, Object> raw = router.execute(
                exec, root, "storage.remove_batch", payload, Duration.ofMinutes(5), null,
                this::executeDataSideRemoval);
        var observed = new LinkedHashMap<String, List<Number>>();
        if (raw.get("observed") instanceof Map<?, ?> m) {
            for (var e : m.entrySet()) {
                if (e.getKey() instanceof String k && e.getValue() instanceof List<?> rawList) {
                    var nums = new ArrayList<Number>(rawList.size());
                    for (Object n : rawList) if (n instanceof Number num) nums.add(num);
                    observed.put(k, nums);
                }
            }
        }
        boolean parentOk = !Boolean.FALSE.equals(raw.get("parent_ok"));
        var orphans = new ArrayList<String>();
        if (raw.get("orphan_children") instanceof List<?> rawOrphans) {
            for (Object o : rawOrphans) if (o instanceof String s) orphans.add(s);
        }
        return new ObserveBatchResult(observed, parentOk, orphans);
    }

    /**
     * Batch-observe multiple active parent archives in ONE unified data-side call, returning only
     * parents that actually have candidate child files on disk, orphan disk children, or empty
     * month directories requiring cleanup.
     */
    @SuppressWarnings("unchecked")
    public Set<String> findParentsNeedingCleanup(
            Path root, List<Map<String, Object>> parentRequests, ExecutionConfig exec) throws IOException {
        if (parentRequests == null || parentRequests.isEmpty()) return Set.of();
        var payload = new LinkedHashMap<String, Object>();
        payload.put("action", "observe_parents");
        payload.put("parents", parentRequests);
        Map<String, Object> raw = router.execute(
                exec, root, "storage.remove_batch", payload, Duration.ofMinutes(10), null,
                this::executeDataSideRemoval);
        var actionable = new java.util.LinkedHashSet<String>();
        if (raw.get("actionable_keys") instanceof List<?> list) {
            for (Object item : list) {
                if (item instanceof String key) actionable.add(key);
            }
        }
        return actionable;
    }

    /** Batch-delete orphan child files and clean empty month/identity dirs in ONE data-side call. */
    public int cleanupOrphansAndDirs(
            Path root,
            List<String> orphanFiles,
            List<String> emptyIdentityDirs,
            String emptyMonthScope,
            String emptyMonthYear,
            ExecutionConfig exec) throws IOException {
        var payload = new LinkedHashMap<String, Object>();
        payload.put("action", "cleanup_extras");
        payload.put("orphan_files", orphanFiles == null ? List.of() : orphanFiles);
        payload.put("empty_identity_dirs", emptyIdentityDirs == null ? List.of() : emptyIdentityDirs);
        if (emptyMonthScope != null && emptyMonthYear != null) {
            payload.put("empty_month_scope", emptyMonthScope);
            payload.put("empty_month_year", emptyMonthYear);
        }
        Map<String, Object> raw = router.execute(
                exec, root, "storage.remove_batch", payload, Duration.ofMinutes(5), null,
                this::executeDataSideRemoval);
        return raw.get("removed_orphans") instanceof Number n ? n.intValue() : 0;
    }

    public static Map<String, List<Number>> observeGroup(Path root, List<?> names) throws IOException {
        Map<String, List<Number>> files = new LinkedHashMap<>();
        try {
            for (Object name : names) {
                String relative = (String) name;
                var observation = LocalFileEvidence.stamp(LocalFileEvidence.checked(root, relative));
                if (observation != null) files.put(relative, observation);
            }
            return files;
        } catch (IllegalArgumentException unsafe) { return Map.of(); }
    }

    public boolean remove(Path root, WorkerRoot guard, Map<String, Object> args) throws IOException {
        List<?> files = (List<?>) args.get("files");
        ExecutionConfig exec = args.get("execution_config") instanceof ExecutionConfig cfg ? cfg : null;

        var dataItems = new ArrayList<Map<String, Object>>();
        var stateItems = new ArrayList<IndexedFile>();
        for (int number = 0; number < files.size(); number++) {
            List<?> entry = (List<?>) files.get(number);
            String rel = (String) entry.get(0);
            List<?> stamp = (List<?>) entry.get(1);
            if (isStateSidePath(rel)) {
                if (!matches(LocalFileEvidence.stamp(LocalFileEvidence.checked(root, rel)), stamp, 5)) {
                    throw changed();
                }
                stateItems.add(new IndexedFile(rel, stamp, number));
            } else {
                var item = new LinkedHashMap<String, Object>();
                item.put("path", rel);
                item.put("stamp", stamp);
                item.put("index", number);
                dataItems.add(item);
            }
        }

        String id = UUID.randomUUID().toString().replace("-", "");
        if (guard != null) guard.checked();
        Path journal = journal(root, "local-delete-" + id + ".json");
        FileOperations.writeAtomic(journal, mapper.writeValueAsBytes(Map.of("kind", "local_delete", "files", files)), true);
        try {
            if (!dataItems.isEmpty()) {
                var stagePayload = new LinkedHashMap<String, Object>();
                stagePayload.put("action", "stage");
                stagePayload.put("id", id);
                stagePayload.put("files", dataItems);
                router.execute(exec, root, "storage.remove_batch", stagePayload, Duration.ofMinutes(10), null,
                        this::executeDataSideRemoval);
            }
            for (var item : stateItems) {
                if (guard != null) guard.checked();
                Path source = LocalFileEvidence.checked(root, item.rel());
                if (!matches(LocalFileEvidence.stamp(source), item.stamp(), 4)) throw changed();
                Files.move(source, destination(source, id, item.index()), StandardCopyOption.ATOMIC_MOVE);
            }
            if (guard != null) guard.checked();
            storage.removalCommit(Map.of("path", database(root), "id", id,
                    "keys", args.get("keys"), "identities", args.get("identities")));
        } catch (IOException | RuntimeException error) {
            try {
                if (guard != null) guard.checked();
                finish(root, journal, id, files, exec);
            } catch (IOException | RuntimeException recoveryError) {
                error.addSuppressed(recoveryError);
            }
            throw error;
        }
        if (guard != null) guard.checked();
        return finish(root, journal, id, files, exec);
    }

    public boolean recover(Path root, String name) throws IOException {
        var match = JOURNAL.matcher(name);
        if (!match.matches()) throw new IllegalArgumentException("无效的本地删除记录。");
        Path journal = journal(root, name);
        if (!Files.isRegularFile(journal, LinkOption.NOFOLLOW_LINKS)) return true;
        var body = mapper.readTree(journal.toFile());
        if (!"local_delete".equals(body.path("kind").asText()) || !body.path("files").isArray())
            throw new IllegalArgumentException("无效的本地删除记录。");
        return finish(root, journal, match.group(1), mapper.convertValue(body.get("files"), List.class), null);
    }

    private boolean finish(Path root, Path journal, String id, List<?> files, ExecutionConfig exec)
            throws IOException {
        Map<String, Object> commit = Map.of("path", database(root), "id", id);
        boolean committed = Boolean.TRUE.equals(storage.removalCommitted(commit));
        boolean pending = false;

        var dataItems = new ArrayList<Map<String, Object>>();
        var stateItems = new ArrayList<IndexedFile>();
        for (int number = 0; number < files.size(); number++) {
            List<?> entry = (List<?>) files.get(number);
            String rel = (String) entry.get(0);
            List<?> stamp = (List<?>) entry.get(1);
            if (isStateSidePath(rel)) {
                stateItems.add(new IndexedFile(rel, stamp, number));
            } else {
                var item = new LinkedHashMap<String, Object>();
                item.put("path", rel);
                item.put("stamp", stamp);
                item.put("index", number);
                dataItems.add(item);
            }
        }

        if (!dataItems.isEmpty()) {
            var finishPayload = new LinkedHashMap<String, Object>();
            finishPayload.put("action", "finish");
            finishPayload.put("id", id);
            finishPayload.put("committed", committed);
            finishPayload.put("files", dataItems);
            Map<String, Object> res = router.execute(
                    exec, root, "storage.remove_batch", finishPayload, Duration.ofMinutes(10), null,
                    this::executeDataSideRemoval);
            if (Boolean.TRUE.equals(res.get("pending"))) pending = true;
        }

        for (var item : stateItems) {
            Path original = LocalFileEvidence.checked(root, item.rel());
            Path staged = destination(original, id, item.index());
            var current = LocalFileEvidence.stamp(staged);
            if (current == null) continue;
            if (!matches(current, item.stamp(), 4))
                throw new IllegalArgumentException("待清理的文件已变化，请检查本地数据目录。");
            if (committed) {
                try {
                    Files.deleteIfExists(staged);
                } catch (FileSystemException error) {
                    pending = true;
                }
            } else if (LocalFileEvidence.stamp(original) == null) {
                Files.move(staged, original, StandardCopyOption.ATOMIC_MOVE);
            } else {
                throw new IllegalArgumentException("原文件位置已被占用，无法恢复本地数据。");
            }
        }

        if (pending) return false;
        Files.delete(journal);
        if (committed) storage.removalForget(commit);
        return true;
    }

    /**
     * Unified data-side handler for {@code storage.remove_batch} executed identically in local
     * mode and inside {@code DataLocalWorker} over SSH. Never touches SQLite or {@code .state/state}.
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> executeDataSideRemoval(
            Path root,
            Map<String, Object> payload,
            int ioConcurrency,
            Consumer<Map<String, Object>> onProgress) throws IOException {
        String action = String.valueOf(payload.getOrDefault("action", ""));
        return switch (action) {
            case "observe" -> handleObserve(root, payload);
            case "observe_parents" -> handleObserveParents(root, payload);
            case "stage" -> handleStage(root, payload);
            case "finish" -> handleFinish(root, payload);
            case "cleanup_extras" -> handleCleanupExtras(root, payload);
            default -> throw new IllegalArgumentException("Unsupported removal batch action: " + action);
        };
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> handleObserveParents(Path root, Map<String, Object> payload) throws IOException {
        List<?> rawParents = payload.get("parents") instanceof List<?> list ? list : List.of();
        var actionableKeys = new ArrayList<String>();
        var stampCache = new HashMap<String, java.util.Optional<List<Number>>>();
        for (Object rawItem : rawParents) {
            if (!(rawItem instanceof Map<?, ?> item)) continue;
            String key = item.get("key") instanceof String s ? s : null;
            if (key == null || key.isBlank()) continue;
            if (item.get("parent_check") instanceof Map<?, ?> pc) {
                String visibleRel = pc.get("visible") instanceof String s ? s : null;
                String immutableRel = pc.get("immutable") instanceof String s ? s : null;
                long expectedSize = pc.get("expected_size") instanceof Number n ? n.longValue() : -1L;
                long expectedMtime = pc.get("expected_mtime") instanceof Number n ? n.longValue() : Long.MIN_VALUE;
                var visibleStamp = cachedStamp(root, visibleRel, stampCache);
                var immutableStamp = cachedStamp(root, immutableRel, stampCache);
                boolean parentOk = visibleStamp != null
                        && visibleStamp.get(2).longValue() == expectedSize
                        && LocalFileEvidence.sameMtime(visibleStamp.get(3).longValue(), expectedMtime)
                        && immutableStamp != null
                        && immutableStamp.get(2).longValue() == expectedSize
                        && LocalFileEvidence.sameMtime(immutableStamp.get(3).longValue(), expectedMtime);
                if (!parentOk) continue;
            }
            boolean needsCleanup = false;
            if (item.get("paths") instanceof List<?> paths) {
                for (Object rawPath : paths) {
                    if (!(rawPath instanceof String rel) || rel.isBlank() || isStateSidePath(rel)) continue;
                    if (cachedStamp(root, rel, stampCache) != null) {
                        needsCleanup = true;
                        break;
                    }
                }
            }
            String scope = item.get("scope") instanceof String s ? s : null;
            String parentPeriod = item.get("parent_period") instanceof String s ? s : null;
            if (!needsCleanup && scope != null && parentPeriod != null) {
                if (!LocalArchiveAggregator.findDiskChildFiles(root, scope, parentPeriod).isEmpty()) {
                    needsCleanup = true;
                } else if (parentPeriod.length() == 4 && hasEmptyMonthDir(root, scope, parentPeriod)) {
                    needsCleanup = true;
                }
            }
            if (needsCleanup) actionableKeys.add(key);
        }
        return Map.of("actionable_keys", actionableKeys, "checked", rawParents.size());
    }

    private static List<Number> cachedStamp(
            Path root, String rel, Map<String, java.util.Optional<List<Number>>> cache) throws IOException {
        if (rel == null || rel.isBlank()) return null;
        var cached = cache.get(rel);
        if (cached != null) return cached.orElse(null);
        List<Number> stamp;
        try {
            stamp = LocalFileEvidence.stamp(LocalFileEvidence.checked(root, rel));
        } catch (IllegalArgumentException unsafe) {
            stamp = null;
        }
        cache.put(rel, java.util.Optional.ofNullable(stamp));
        return stamp;
    }

    private static boolean hasEmptyMonthDir(Path root, String scope, String year) throws IOException {
        Path yearDir = LocalFileEvidence.checked(root, "data/" + scope + "/" + year);
        if (!Files.isDirectory(yearDir, LinkOption.NOFOLLOW_LINKS)) return false;
        try (var stream = Files.list(yearDir)) {
            for (Path sub : stream.toList()) {
                if (Files.isDirectory(sub, LinkOption.NOFOLLOW_LINKS)
                        && sub.getFileName().toString().matches("[0-9]{2}")) {
                    try (var subEntries = Files.list(sub)) {
                        if (subEntries.findAny().isEmpty()) return true;
                    }
                }
            }
        }
        return false;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> handleObserve(Path root, Map<String, Object> payload) throws IOException {
        boolean parentOk = true;
        if (payload.get("parent_check") instanceof Map<?, ?> pc) {
            String visibleRel = pc.get("visible") instanceof String s ? s : null;
            String immutableRel = pc.get("immutable") instanceof String s ? s : null;
            long expectedSize = pc.get("expected_size") instanceof Number n ? n.longValue() : -1L;
            long expectedMtime = pc.get("expected_mtime") instanceof Number n ? n.longValue() : Long.MIN_VALUE;
            var visibleStamp = visibleRel == null ? null : LocalFileEvidence.stamp(LocalFileEvidence.checked(root, visibleRel));
            var immutableStamp = immutableRel == null ? null : LocalFileEvidence.stamp(LocalFileEvidence.checked(root, immutableRel));
            parentOk = visibleStamp != null
                    && visibleStamp.get(2).longValue() == expectedSize
                    && LocalFileEvidence.sameMtime(visibleStamp.get(3).longValue(), expectedMtime)
                    && immutableStamp != null
                    && immutableStamp.get(2).longValue() == expectedSize
                    && LocalFileEvidence.sameMtime(immutableStamp.get(3).longValue(), expectedMtime);
        }
        var observed = new LinkedHashMap<String, List<Number>>();
        if (payload.get("paths") instanceof List<?> paths) {
            for (Object raw : paths) {
                if (!(raw instanceof String rel) || rel.isBlank() || isStateSidePath(rel)) continue;
                try {
                    var stamp = LocalFileEvidence.stamp(LocalFileEvidence.checked(root, rel));
                    if (stamp != null) observed.put(rel, stamp);
                } catch (IllegalArgumentException unsafe) {
                    // Skip unsafe path candidates cleanly, matching observeGroup semantics.
                }
            }
        }
        var orphans = new ArrayList<String>();
        if (payload.get("orphan_scope") instanceof String scope
                && payload.get("orphan_parent_period") instanceof String parentPeriod) {
            for (Path diskChild : LocalArchiveAggregator.findDiskChildFiles(root, scope, parentPeriod)) {
                orphans.add(root.relativize(diskChild.toAbsolutePath().normalize()).toString().replace('\\', '/'));
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("observed", observed);
        out.put("parent_ok", parentOk);
        out.put("orphan_children", orphans);
        return out;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> handleStage(Path root, Map<String, Object> payload) throws IOException {
        String id = validateDeletionId(payload.get("id"));
        List<Map<String, Object>> files = payload.get("files") instanceof List<?> raw
                ? (List<Map<String, Object>>) raw : List.of();
        // Verify all stamps before moving any file.
        for (var item : files) {
            String rel = requireDataSidePath(item.get("path"));
            List<?> expected = (List<?>) item.get("stamp");
            if (!matches(LocalFileEvidence.stamp(LocalFileEvidence.checked(root, rel)), expected, 5)) {
                throw changed();
            }
        }
        int moved = 0;
        for (var item : files) {
            String rel = requireDataSidePath(item.get("path"));
            List<?> expected = (List<?>) item.get("stamp");
            int index = ((Number) item.get("index")).intValue();
            Path source = LocalFileEvidence.checked(root, rel);
            if (!matches(LocalFileEvidence.stamp(source), expected, 4)) throw changed();
            Files.move(source, destination(source, id, index), StandardCopyOption.ATOMIC_MOVE);
            moved++;
        }
        return Map.of("staged", moved);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> handleFinish(Path root, Map<String, Object> payload) throws IOException {
        String id = validateDeletionId(payload.get("id"));
        boolean committed = Boolean.TRUE.equals(payload.get("committed"));
        List<Map<String, Object>> files = payload.get("files") instanceof List<?> raw
                ? (List<Map<String, Object>>) raw : List.of();
        boolean pending = false;
        int finished = 0;
        for (var item : files) {
            String rel = requireDataSidePath(item.get("path"));
            List<?> expected = (List<?>) item.get("stamp");
            int index = ((Number) item.get("index")).intValue();
            Path original = LocalFileEvidence.checked(root, rel);
            Path staged = destination(original, id, index);
            var current = LocalFileEvidence.stamp(staged);
            if (current == null) continue;
            if (!matches(current, expected, 4)) {
                throw new IllegalArgumentException("待清理的文件已变化，请检查本地数据目录。");
            }
            if (committed) {
                try {
                    Files.deleteIfExists(staged);
                    finished++;
                } catch (FileSystemException error) {
                    pending = true;
                }
            } else if (LocalFileEvidence.stamp(original) == null) {
                Files.move(staged, original, StandardCopyOption.ATOMIC_MOVE);
                finished++;
            } else {
                throw new IllegalArgumentException("原文件位置已被占用，无法恢复本地数据。");
            }
        }
        return Map.of("pending", pending, "finished", finished);
    }

    private Map<String, Object> handleCleanupExtras(Path root, Map<String, Object> payload) throws IOException {
        int removedOrphans = 0;
        if (payload.get("orphan_files") instanceof List<?> orphans) {
            for (Object raw : orphans) {
                if (!(raw instanceof String rel) || rel.isBlank() || !rel.startsWith("data/")) continue;
                Path file = LocalFileEvidence.checked(root, rel);
                if (Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) && Files.deleteIfExists(file)) {
                    removedOrphans++;
                }
            }
        }
        if (payload.get("empty_identity_dirs") instanceof List<?> ids) {
            for (Object raw : ids) {
                if (!(raw instanceof String id) || id.isBlank()) continue;
                for (String prefix : List.of(".state/history/", ".state/staging/")) {
                    try {
                        Path dir = LocalFileEvidence.checked(root, prefix + id);
                        if (Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS)) {
                            Files.deleteIfExists(dir);
                        }
                    } catch (DirectoryNotEmptyException ignored) {
                        // Still holds files; leave untouched.
                    } catch (IOException | IllegalArgumentException ignored) {
                        // Best-effort empty directory cleanup.
                    }
                }
            }
        }
        if (payload.get("empty_month_scope") instanceof String scope
                && payload.get("empty_month_year") instanceof String year
                && year.matches("[0-9]{4}")) {
            try {
                Path yearDir = LocalFileEvidence.checked(root, "data/" + scope + "/" + year);
                if (Files.isDirectory(yearDir, LinkOption.NOFOLLOW_LINKS)) {
                    try (var children = Files.list(yearDir)) {
                        for (Path child : children.toList()) {
                            if (!Files.isDirectory(child, LinkOption.NOFOLLOW_LINKS)) continue;
                            if (!child.getFileName().toString().matches("[0-9]{2}")) continue;
                            try {
                                Files.deleteIfExists(child);
                            } catch (DirectoryNotEmptyException ignored) {
                                // Still holds files.
                            }
                        }
                    }
                }
            } catch (IOException | IllegalArgumentException ignored) {
                // Best-effort empty directory cleanup.
            }
        }
        return Map.of("removed_orphans", removedOrphans);
    }

    private record IndexedFile(String rel, List<?> stamp, int index) {}

    private static boolean isStateSidePath(String rel) {
        return rel != null && rel.startsWith(".state/state/");
    }

    private static String requireDataSidePath(Object raw) {
        if (!(raw instanceof String rel) || rel.isBlank() || isStateSidePath(rel)) {
            throw new IllegalArgumentException("Invalid data-side removal path: " + raw);
        }
        return rel;
    }

    private static String validateDeletionId(Object raw) {
        if (!(raw instanceof String id) || !id.matches("[a-f0-9]{32}")) {
            throw new IllegalArgumentException("Invalid deletion batch id");
        }
        return id;
    }

    private static boolean matches(List<? extends Number> current, List<?> expected, int count) {
        if (current == null || expected.size() < count) return false;
        for (int i = 0; i < count; i++) {
            if (!(expected.get(i) instanceof Number number) || !current.get(i).toString().equals(number.toString()))
                return false;
        }
        return true;
    }

    private static IllegalArgumentException changed() {
        return new IllegalArgumentException("本地文件已变化，请重新预览后再删除。");
    }

    private static String database(Path root) throws IOException {
        return LocalFileEvidence.checked(root, ".state/state/index.sqlite3").toString();
    }

    private static Path destination(Path path, String id, int index) {
        return path.resolveSibling(".fqdb-delete-" + id + "-" + index);
    }

    private static Path journal(Path root, String name) throws IOException {
        return LocalFileEvidence.checked(root, ".state/commits/" + name);
    }
}
