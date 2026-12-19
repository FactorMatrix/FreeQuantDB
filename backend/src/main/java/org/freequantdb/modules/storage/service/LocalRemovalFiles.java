package org.freequantdb.modules.storage.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.repository.LocalRemovalStorage;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/** Stage exact package names, commit inventory visibility, then unlink recoverably. */
@Service
public class LocalRemovalFiles {
    private static final Pattern JOURNAL = Pattern.compile("local-delete-([a-f0-9]{32})\\.json");
    private final LocalRemovalStorage storage;
    private final AsyncOperations jobs;
    private final ObjectMapper mapper;

    public LocalRemovalFiles(LocalRemovalStorage storage, AsyncOperations jobs, ObjectMapper mapper) {
        this.storage = storage;
        this.jobs = jobs;
        this.mapper = mapper;
    }

    @SdkOperation("removal.observe")
    public CompletableFuture<Map<String,Object>> removalObserve(Map<String, Object> args) {
        return localRemovalFiles(Step.OBSERVE, args);
    }

    @SdkOperation("removal.execute")
    public CompletableFuture<Map<String,Object>> removalExecute(Map<String, Object> args) {
        return localRemovalFiles(Step.EXECUTE, args);
    }

    private enum Step {
        OBSERVE, EXECUTE
    }

    private CompletableFuture<Map<String,Object>> localRemovalFiles(Step operation, Map<String, Object> args) {
        Path root = Path.of((String) args.get("root")).toAbsolutePath().normalize();
        return jobs.submit(() -> {
            try {
                return switch (operation) {
                    case OBSERVE -> Map.of("groups", observe(root, (List<?>) args.get("groups")));
                    case EXECUTE -> Map.of("cleaned", remove(root, null, args));
                    default -> throw new IllegalArgumentException("Unknown local removal operation");
                };
            } catch (AccessDeniedException error) {
                throw new IllegalArgumentException("本地文件正在被占用，请关闭正在读取它的程序后重试。", error);
            } catch (IOException error) {
                throw new IllegalArgumentException("本地文件操作失败：" + error.getMessage(), error);
            }
        });
    }

    private static List<Object> observe(Path root, List<?> requested) throws IOException {
        List<Object> groups = new ArrayList<>(requested.size());
        for (Object group : requested) {
            groups.add(observeGroup(root, (List<?>) group));
        }
        return groups;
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
        for (Object item : files) {
            List<?> entry = (List<?>) item;
            if (!matches(LocalFileEvidence.stamp(LocalFileEvidence.checked(root, (String) entry.get(0))),
                    (List<?>) entry.get(1), 5)) throw changed();
        }
        String id = UUID.randomUUID().toString().replace("-", "");
        if (guard != null) guard.checked();
        Path journal = journal(root, "local-delete-" + id + ".json");
        FileOperations.writeAtomic(journal, mapper.writeValueAsBytes(Map.of("kind", "local_delete", "files", files)), true);
        try {
            for (int number = 0; number < files.size(); number++) {
                var entry = (List<?>) files.get(number);
                if (guard != null) guard.checked();
                Path source = LocalFileEvidence.checked(root, (String) entry.get(0));
                // Renaming a path can change ctime for other names of the same inode.
                if (!matches(LocalFileEvidence.stamp(source), (List<?>) entry.get(1), 4)) throw changed();
                Files.move(source, destination(source, id, number), StandardCopyOption.ATOMIC_MOVE);
            }
            if (guard != null) guard.checked();
            storage.removalCommit(Map.of("path", database(root), "id", id,
                    "keys", args.get("keys"), "identities", args.get("identities")));
        } catch (IOException | RuntimeException error) {
            try {
                if (guard != null) guard.checked();
                finish(root, journal, id, files);
            } catch (IOException | RuntimeException recoveryError) {
                error.addSuppressed(recoveryError);
            }
            throw error;
        }
        if (guard != null) guard.checked();
        return finish(root, journal, id, files);
    }

    public boolean recover(Path root, String name) throws IOException {
        var match = JOURNAL.matcher(name);
        if (!match.matches()) throw new IllegalArgumentException("无效的本地删除记录。");
        Path journal = journal(root, name);
        if (!Files.isRegularFile(journal, LinkOption.NOFOLLOW_LINKS)) return true;
        var body = mapper.readTree(journal.toFile());
        if (!"local_delete".equals(body.path("kind").asText()) || !body.path("files").isArray())
            throw new IllegalArgumentException("无效的本地删除记录。");
        return finish(root, journal, match.group(1), mapper.convertValue(body.get("files"), List.class));
    }

    private boolean finish(Path root, Path journal, String id, List<?> files) throws IOException {
        Map<String, Object> commit = Map.of("path", database(root), "id", id);
        boolean committed = Boolean.TRUE.equals(storage.removalCommitted(commit));
        boolean pending = false;
        for (int number = 0; number < files.size(); number++) {
            List<?> entry = (List<?>) files.get(number);
            Path original = LocalFileEvidence.checked(root, (String) entry.get(0));
            Path staged = destination(original, id, number);
            var current = LocalFileEvidence.stamp(staged);
            if (current == null) continue;
            if (!matches(current, (List<?>) entry.get(1), 4))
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
