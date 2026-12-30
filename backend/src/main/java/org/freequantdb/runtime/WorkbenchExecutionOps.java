package org.freequantdb.runtime;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.freequantdb.infrastructure.execution.ExecutionConfig;
import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.infrastructure.filesystem.DesktopFolders;
import org.freequantdb.infrastructure.sqlite.MountedStorage;

/**
 * Storage layout, directory switching, data-local SSH execution diagnostics/deployment, and
 * self-upgrade orchestration extracted from {@link ResidentWorkbench}.
 */
@SuppressWarnings("unchecked")
final class WorkbenchExecutionOps {
    private static final List<String> EXECUTION_KEYS = List.of(
            "execution_mode", "ssh_host", "ssh_port", "ssh_user", "ssh_key_path",
            "ssh_use_agent", "remote_root", "worker_path", "worker_java_path", "io_concurrency");

    private final LocalRuntime runtime;
    private final LocalRuntime.Root root;
    private final ForegroundTransfer.Engine engine;
    private final ResidentWorkbench.Services services;

    WorkbenchExecutionOps(
            LocalRuntime runtime,
            LocalRuntime.Root root,
            ForegroundTransfer.Engine engine,
            ResidentWorkbench.Services services) {
        this.runtime = runtime;
        this.root = root;
        this.engine = engine;
        this.services = services;
    }

    private record PathInfo(String path, boolean exists) {
        Map<String, Object> toMap() {
            return Map.of("path", path, "exists", exists);
        }
    }

    private record BrowseFolder(String path, String parent, String separator, Set<String> directories, Set<String> files) {
        Map<String, Object> toMap() {
            var result = new LinkedHashMap<String, Object>();
            result.put("path", path);
            result.put("parent", parent);
            result.put("separator", separator);
            result.put("directories", directories);
            result.put("files", files);
            return result;
        }
    }

    synchronized Map<String, Object> storage(boolean browse, Object value) {
        if (!(value instanceof String text) || text.isBlank() || !Path.of(text).isAbsolute())
            throw new IllegalArgumentException("请选择绝对路径。");
        try {
            Path path = Path.of(text).normalize();
            if (browse) {
                Path folder = path.toRealPath();
                var directories = new TreeSet<String>();
                var files = new TreeSet<String>();
                try (var children = Files.list(folder)) {
                    children.filter(child -> !Files.isSymbolicLink(child)).forEach(child ->
                            (Files.isDirectory(child) ? directories : files).add(child.getFileName().toString()));
                }
                return new BrowseFolder(
                        folder.toString(),
                        folder.getParent() == null ? null : folder.getParent().toString(),
                        folder.getFileSystem().getSeparator(),
                        directories,
                        files).toMap();
            }
            if (System.getenv("FQDB_DATA_DIR") != null)
                throw new IllegalArgumentException("当前数据根由 FQDB_DATA_DIR 指定。");
            Path current = Path.of(root.path()).toRealPath();
            Path ancestor = path;
            while (ancestor != null && !Files.exists(ancestor)) ancestor = ancestor.getParent();
            if (ancestor == null) throw new IllegalArgumentException("目录不可用。");
            Path target = ancestor.toRealPath().resolve(ancestor.relativize(path));
            if (current.equals(target)) {
                root.select();
                var unchanged = new LinkedHashMap<String, Object>();
                unchanged.put("data_dir", root.path());
                unchanged.put("url", null);
                return unchanged;
            }
            if (current.startsWith(target) || target.startsWith(current))
                throw new IllegalArgumentException("请选择独立的数据目录。");
            var next = runtime.open(target.toString(), null);
            Map<String, Object> started = services.asyncOperations()
                    .await(services.workerProcesses().workerStart(Map.of("root", next.path(), "port", 0)));
            var endpoint = (Map<String, Object>) started.get("endpoint");
            Map<String, Object> ticket = next.exchange(endpoint, "/api/action/gateway_open", Map.of());
            next.select();
            return Map.of("url", endpoint.get("url") + "/?session=" + ticket.get("session_id"), "data_dir", next.path());
        } catch (IOException error) {
            throw new IllegalArgumentException("无法访问数据目录。", error);
        }
    }

    Object desktop(boolean choose) {
        return choose ? DesktopFolders.choose(Path.of(root.path())) : DesktopFolders.open(Path.of(root.path(), "data"));
    }

    Map<String, Object> layout(boolean local) {
        var paths = new LinkedHashMap<String, Object>();
        Path rootPath = Path.of(root.path());
        for (String name : List.of("data", "catalog", "state", "staging", "imports", "logs")) {
            Path path = Path.of(root.path(), Set.of("data", "catalog").contains(name) ? "" : ".state", name);
            paths.put(name, new PathInfo(path.toString(), Files.isDirectory(path)).toMap());
        }
        var mount = MountedStorage.inspect(rootPath).toMap();
        var exec = services.executionRouter().config(root.readSettings());
        var execMap = new LinkedHashMap<>(exec.toPublicMap());
        boolean remoteActive = ExecutionRouter.shouldExecuteRemotely(exec, rootPath);
        execMap.put("effective_mode", remoteActive ? ExecutionConfig.MODE_SSH : ExecutionConfig.MODE_LOCAL);
        execMap.put("local_filesystem_bypass", exec.isSsh() && !remoteActive);
        var result = new LinkedHashMap<String, Object>();
        result.put("data_dir", root.path());
        result.put("paths", paths);
        result.put("layout", "current");
        result.put("format_version", 2);
        result.put("storage_can_switch", local && System.getenv("FQDB_DATA_DIR") == null);
        result.put("default_data_dir", LocalRuntime.defaultDirectory());
        result.put("desktop_choose", local && DesktopFolders.available());
        result.put("desktop_open", local && DesktopFolders.canOpen());
        result.put("mount", mount);
        result.put("execution", execMap);
        result.put("worker_version", services.executionRouter().currentVersion());
        return result;
    }

    Object executionTest(Map<String, Object> body) {
        return services.executionRouter().probe(mergeExecutionConfig(body), Path.of(root.path()));
    }

    Object executionInstallWorker(Map<String, Object> body) {
        var exec = mergeExecutionConfig(body);
        Path jar = ExecutionRouter.currentJarPath();
        if (jar == null) {
            throw new IllegalArgumentException("无法定位当前运行的 fqdb-core.jar，请手动上传 Worker JAR。");
        }
        try {
            return services.executionRouter().installWorker(exec, jar, Path.of(root.path()));
        } catch (IOException error) {
            throw new IllegalStateException("安装远程 Worker 失败：" + error.getMessage(), error);
        }
    }

    String currentVersion() {
        return services.upgradeService().currentVersion();
    }

    boolean isUpgradeInProgress() {
        return services.upgradeService().isUpgradeActive(Path.of(root.cachedPath()), isContainer());
    }

    Map<String, Object> upgradeHint() {
        return services.upgradeService().cachedHint(Path.of(root.cachedPath()), isContainer());
    }

    Map<String, Object> upgradeStatus() {
        return services.upgradeService().status(Path.of(root.path()), root.settings(), isContainer());
    }

    Map<String, Object> upgradeCheck(boolean force) {
        return services.upgradeService().check(Path.of(root.path()), root.settings(), isContainer(), force);
    }

    Map<String, Object> upgradeSettings(Map<String, Object> body) {
        var updates = new LinkedHashMap<String, Object>();
        if (body.containsKey("channel")) updates.put("upgrade_channel", body.get("channel"));
        if (body.containsKey("auto_upgrade")) updates.put("auto_upgrade", body.get("auto_upgrade"));
        engine.configure(updates);
        return upgradeStatus();
    }

    Map<String, Object> upgradeStart(Map<String, Object> body, int webPort, Runnable onShutdown) {
        String version = body.get("version") instanceof String s && !s.isBlank() ? s.strip() : null;
        String channel = body.get("channel") instanceof String s && !s.isBlank() ? s.strip() : null;
        return services.upgradeService().startUpgrade(
                Path.of(root.path()), root.settings(), isContainer(),
                webPort, version, channel, onShutdown);
    }

    private ExecutionConfig mergeExecutionConfig(Map<String, Object> body) {
        var merged = new LinkedHashMap<>(root.readSettings());
        if (body != null) {
            for (String key : EXECUTION_KEYS) {
                if (body.containsKey(key)) merged.put(key, body.get(key));
            }
        }
        return services.executionRouter().config(merged);
    }

    private static boolean isContainer() {
        return "1".equals(System.getenv("FQDB_CONTAINER"));
    }
}
