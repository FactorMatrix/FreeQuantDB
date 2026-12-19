package org.freequantdb.runtime;

import org.freequantdb.modules.seeding.dto.ProviderRequest;
import org.freequantdb.modules.query.service.MarketAudit;
import org.freequantdb.modules.query.service.AuditRepair;

import org.freequantdb.modules.download.dto.TaskCommand;
import org.freequantdb.modules.query.dto.CheckRequest;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.CountDownLatch;

/** One workbench per locked root. The owner loop and interactive controls share the same engine. */
@SuppressWarnings("unchecked")
public final class ResidentWorkbench {
    private final MarketAudit audits;
    private final AuditRepair repairs;
    private final LocalRuntime runtime;
    private final LocalRuntime.Root root;
    private final ForegroundTransfer.Engine engine;
    private final CountDownLatch stop;

    ResidentWorkbench(LocalRuntime runtime, LocalRuntime.Root root, ForegroundTransfer.Engine engine, CountDownLatch stop,
                      MarketAudit audits, AuditRepair repairs) {
        this.audits = audits;
        this.repairs = repairs;
        this.runtime = runtime;
        this.root = root;
        this.engine = engine;
        this.stop = stop;
    }

    public void shutdown() { stop.countDown(); }

    public Map<String,Object> context() {
        synchronized (engine) {
            var args = new HashMap<String,Object>();
            args.put("authorized",engine.ids());
            args.put("session",engine.activeSession());
            args.put("workspace",engine.scheduler);
            return args;
        }
    }

    private Map<String,Object> request() {
        var args = context();
        args.put("root",root.path());
        args.put("primary",root.primary());
        args.put("default_source",root.defaultSource());
        args.put("scheduler",engine.scheduler);
        return args;
    }

    private Map<String,Object> settings() {
        var result = new LinkedHashMap<String,Object>();
        result.put("settings",root.settings());
        result.put("default_catalog_source",root.defaultSource());
        result.put("data_dir",root.path());
        result.put("subscriptions",root.storage("registry.subscriptions",Map.of()));
        return result;
    }

    private Map<String,Object> activity(boolean failed) {
        Map<String,Object> result = new HashMap<>(root.<Map<String,Object>>storage("storage.task_activity",Map.of("include_failed",failed)));
        var active = new HashSet<>((List<String>)context().get("authorized"));
        result.put("ids",((List<?>)result.get("ids")).stream().filter(active::contains).toList());
        return result;
    }

    private Object overview(boolean summary, Map<String,Object> params) {
        var args = request();
        args.put("readonly",true);
        args.put("history",true);
        args.put("activity",false);
        Map<String,Object> snapshot = runtime.call("overview.read",args);
        var status = new LinkedHashMap<>((Map<String,Object>)snapshot.get("status"));
        var data = (Map<String,Object>)snapshot.get("summary");
        if (!summary) {
            if ("true".equals(params.get("activity"))) status.put("activity",activity(true));
            if (data != null && !Objects.equals(params.get("generation"),status.get("generation"))) status.put("summary",data);
            return status;
        }
        Map<String,Object> plan = runtime.call("workbench.summary",Map.of("today",LocalDate.now().toString(),
                "include_runtime",params.getOrDefault("include_runtime","true")));
        var result = new LinkedHashMap<>(data == null ? (Map<String,Object>)plan.get("empty") : data);
        if (Boolean.TRUE.equals(plan.get("activity"))) status.put("activity",activity(true));
        if (Boolean.TRUE.equals(plan.get("runtime"))) result.put("runtime",runtimeView());
        result.put("snapshot",status);
        return result;
    }

    private Map<String,Object> runtimeView() {
        var result = settings();
        synchronized (engine) {
            String session = engine.activeSession();
            List<?> rows = session == null ? List.of() : runtime.call("bt.session.transfers", Map.of("session",session));
            result.put("transfers",rows);
            if (session != null) {
                Map<String,Object> listener = runtime.call("bt.session.listener",Map.of("session",session));
                result.put("listen_port",listener.get("listen_port"));
                result.put("listening",listener.get("listening"));
            }
            result.put("provider",engine.seeding);
            result.put("provider_parent_pid",engine.providerParent);
            result.put("provision",engine.provision);
            result.put("provider_issues",engine.issues);
            result.putAll(runtime.<Map<String,Object>>call("downloads.runtime_totals",Map.of("rows",rows)));
            result.putAll(session == null
                    ? runtime.<Map<String,Object>>call("peers.upload_limit",Map.of("receiving",false,"seed_limit",engine.settings.get("upload_limit")))
                    : runtime.<Map<String,Object>>call("bt.session.upload_policy",Map.of("session",session)));
        }
        return result;
    }

    public Map<String,Object> startProvider(ProviderRequest request) {
        synchronized (engine) { return providerView(engine.startProvider(request)); }
    }

    public Map<String,Object> stopProvider(Long parentPid) {
        synchronized (engine) { return providerView(engine.stopProvider(parentPid)); }
    }

    private Map<String,Object> providerView(ForegroundTransfer.Engine.ProviderResult result) {
        var view = runtimeView();
        view.put("provider",result.enabled());
        view.put("enabled",result.enabled());
        view.put("provision",result.provision());
        view.put("service_running",true);
        return view;
    }

    public Object status() {
        var result = runtimeView();
        result.put("data_root_in_use",true);
        result.put("service_running", stop.getCount() > 0);
        result.put("datasets",root.storage("registry.datasets",Map.of()));
        var args = context();
        args.put("tasks",root.storage("storage.task_list",Map.of()));
        result.put("tasks",runtime.call("downloads.task_views",args));
        return result;
    }

    public synchronized Map<String,Object> storage(String operation, Object value) {
        if (!(value instanceof String text) || text.isBlank() || !Path.of(text).isAbsolute())
            throw new IllegalArgumentException("请选择绝对路径。");
        try {
            Path path = Path.of(text).normalize();
            if ("list".equals(operation)) {
                Path folder = path.toRealPath();
                var directories = new TreeSet<String>();
                var files = new TreeSet<String>();
                try (var children = Files.list(folder)) {
                    children.filter(child -> !Files.isSymbolicLink(child)).forEach(child ->
                            (Files.isDirectory(child) ? directories : files).add(child.getFileName().toString()));
                }
                var result = new LinkedHashMap<String,Object>();
                result.put("path",folder.toString());
                result.put("parent",folder.getParent() == null ? null : folder.getParent().toString());
                result.put("separator",folder.getFileSystem().getSeparator());
                result.put("directories",directories);
                result.put("files",files);
                return result;
            }
            if (!"switch".equals(operation)) throw new IllegalArgumentException("未知目录操作。");
            if (System.getenv("FQDB_DATA_DIR") != null)
                throw new IllegalArgumentException("当前数据根由 FQDB_DATA_DIR 指定。");
            Path current = Path.of(root.path()).toRealPath();
            Path ancestor = path;
            while (ancestor != null && !Files.exists(ancestor)) ancestor = ancestor.getParent();
            if (ancestor == null) throw new IllegalArgumentException("目录不可用。");
            Path target = ancestor.toRealPath().resolve(ancestor.relativize(path));
            if (current.equals(target)) { root.select(); return Map.of("data_dir",root.path()); }
            if (current.startsWith(target) || target.startsWith(current))
                throw new IllegalArgumentException("请选择独立的数据目录。");
            var next = runtime.open(target.toString(),null);
            Map<String,Object> started = runtime.await("worker.start",Map.of("root",next.path(),"port",0));
            var endpoint = (Map<?,?>)started.get("endpoint");
            next.select();
            return Map.of("url",endpoint.get("url"),"data_dir",next.path());
        } catch (java.io.IOException error) {
            throw new IllegalArgumentException("无法访问数据目录。",error);
        }
    }

    private Object layout() {
        var paths = new LinkedHashMap<String,Object>();
        for (String name : List.of("data","catalog","state","staging","imports","logs")) {
            Path path = Path.of(root.path(),Set.of("data","catalog").contains(name) ? "" : ".state",name);
            paths.put(name,Map.of("path",path.toString(),"exists",Files.isDirectory(path)));
        }
        return Map.of("data_dir",root.path(),"paths",paths,"layout","current","format_version",2);
    }

    public Object view(String name, Map<String,Object> params) {
        return switch (name) {
            case "summary","overview_status" -> overview(name.equals("summary"),params);
            case "settings" -> settings();
            case "runtime" -> runtimeView();
            case "layout" -> layout();
            case "coverage_downloads" -> activity("true".equals(params.get("activity")));
            case "browse","audit","package" -> {
                var args = request();
                args.put("readonly",true);
                if (name.equals("package")) {
                    args.put("path",params.get("catalog_path"));
                    yield runtime.await("workbench.package",args).get("value");
                }
                args.put("scope",params.get("dataset") + "/" + params.get("frequency"));
                var filters = new HashMap<>(params);
                filters.put("start",params.get("start_date"));
                filters.put("end",params.get("end_date"));
                filters.putIfAbsent("offset",0);
                filters.putIfAbsent("limit",40);
                args.put("filters",filters);
                yield runtime.await("workbench.scope_browse",args).get("value");
            }
            default -> throw new IllegalArgumentException("Unknown console view: " + name);
        };
    }

    public Map<String,Object> check(CheckRequest scope) throws java.io.IOException {
        return audits.check(Path.of(root.path()),root.primary(),scope);
    }

    public Map<String,Object> repair(Map<String,Object> report, boolean dryRun) throws java.io.IOException {
        synchronized (engine) {
            var result = repairs.repair(Path.of(root.path()),report,dryRun);
            if (!dryRun) engine.authorize((List<String>)result.get("task_ids"), true);
            return result;
        }
    }

    public Object action(String name, Map<String,Object> body) {
        var args = request();
        args.put("body",body);
        switch (name) {
            case "shutdown": return Map.of("status","stopping");
            case "overview_refresh":
                args.put("force",true);
                args.put("history",true);
                args.put("readonly",true);
                args.put("activity",false);
                return runtime.call("overview.status",args);
            case "transfer_states":
                args.put("ids",taskIds(body));
                return root.storage("downloads.selected_states",args);
            case "task_history_remove","task_history_clear":
                return root.storage(name.endsWith("clear") ? "storage.clear_task_history" : "storage.remove_task_history",
                        name.endsWith("clear") ? Map.of() : Map.of("id",taskIds(body).get(0)));
            case "sync","download_package","sdk_download":
                synchronized (engine) {
                    var result = (Map<String,Object>)runtime.await(switch (name) {
                        case "sdk_download" -> "sdk.enqueue";
                        case "download_package" -> "catalog.download_package";
                        default -> "catalog.enqueue";
                    },args).get("value");
                    engine.authorize((List<String>)result.get("task_ids"),true);
                    return result;
                }
            case "register":
                runtime.call("schema.parts",body);
                var schema = new LinkedHashMap<>(body);
                schema.put("version",body.get("format_version"));
                runtime.call("schema.version",schema);
                if (!(body.get("fields") instanceof Map<?,?> fields) || fields.isEmpty()
                        || !(body.get("primary_key") instanceof List<?> keys) || keys.isEmpty()
                        || !fields.keySet().containsAll(keys) || !(body.get("timezone") instanceof String zone) || zone.isBlank())
                    throw new IllegalArgumentException("Invalid dataset descriptor");
                root.storage("registry.register",Map.of("id",body.get("id"),"body",body));
                return root.storage("registry.dataset",Map.of("id",body.get("id")));
            case "subscribe": return runtime.<Map<String,Object>>call("subscriptions.owner_subscribe",args).get("result");
            case "unsubscribe":
                args.put("id",body.get("id"));
                return runtime.call("subscriptions.owner_unsubscribe",args);
            case "plan": return runtime.await("catalog.plan",args).get("value");
            case "catalog_refresh","update": return root.refresh(body.get("source"));
            case "catalog_import":
                args.put("source",body.get("source"));
                args.put("relative",body.get("relative"));
                return runtime.await("catalog.import_files",args).get("value");
            case "catalog_check","catalog_scan","catalog_verify_hash":
                args.put("path",body.get("catalog_path"));
                if (name.equals("catalog_verify_hash")) return runtime.await("catalog.verify_hash",args).get("value");
                args.put("deep",name.equals("catalog_check") || Boolean.TRUE.equals(body.get("deep")));
                var report = (Map<?,?>)runtime.await("catalog.inspect_files",args).get("value");
                if (name.equals("catalog_scan")) return report;
                if (!(report.get("packages") instanceof List<?> packages) || packages.size() != 1)
                    throw new IllegalArgumentException("Expected a visible package");
                return packages.get(0);
            case "local_delete_preview","local_delete":
                synchronized (engine) {
                    args.put("dataset",body.get("dataset"));
                    args.put("frequency",body.get("frequency"));
                    args.put("ids",body.get("ids"));
                    var change = runtime.await(name.endsWith("preview") ? "removal.preview_packages" : "removal.delete_packages",args);
                    if (name.equals("local_delete")) {
                        engine.rescan = true;
                        runtime.call("overview.invalidate",args);
                    }
                    return change;
                }
            case "source":
                args.put("source",body.get("source"));
                args.put("activate",true);
                return runtime.await("catalog.refresh",args).get("value");
            case "catalog_source_save","source_remove":
                for (String key : List.of("source","previous","make_default")) args.put(key,body.get(key));
                return runtime.await(name.equals("source_remove") ? "catalog.remove_source" : "catalog.save_source",args).get("value");
            case "jobs": return Map.of("jobs",runtime.<Object>call("jobs.scheduler_list",args));
            case "job_cancel":
                args.put("id",body.get("id"));
                args.put("values",Map.of("status","cancelled"));
                runtime.call("jobs.scheduler_set",args);
                return runtime.call("jobs.scheduler_get",args);
            case "job_status":
                args.put("id",body.get("id"));
                return runtime.call("jobs.scheduler_get",args);
            case "job_submit":
                if (!"catalog_refresh".equals(body.get("kind"))) throw new IllegalArgumentException("Unsupported workbench job");
                args.put("kind",body.get("kind"));
                args.put("args",body.getOrDefault("args",Map.of()));
                return runtime.call("jobs.scheduler_submit",args);
            case "catalog_source_test":
                return runtime.await("catalog.test_mirror",Map.of("root",root.path(),"base",
                        org.freequantdb.modules.catalog.model.CatalogLocation.root((String)body.get("source")))).get("value");
            case "catalog_describe":
                return runtime.await("publication.describe",Map.of("root",root.path(),"path",body.get("catalog_path"),
                        "source",body.get("input_path"),"creator","FreeQuantDB")).get("value");
            case "peers_list","peers_add","peers_enable","peers_remove","priority_list","priority_set","priority_remove","priority_enable":
                return engine.peer(name,body);
            case "settings": return engine.configure(body);
            default:
                if (name.startsWith("easytier_")) {
                    String session;
                    synchronized (engine) {
                        session = name.equals("easytier_host_start") ? engine.session() : engine.activeSession();
                    }
                    return engine.network.action(name,body,session);
                }
                throw new IllegalArgumentException("Unknown action: " + name);
        }
    }

    public Object control(TaskCommand command) { return engine.control(command); }

    private static List<String> taskIds(Map<String,Object> body) {
        Object raw = body.containsKey("ids") ? body.get("ids") : Collections.singletonList(body.get("id"));
        if (!(raw instanceof List<?> ids) || ids.isEmpty() || ids.stream().anyMatch(id -> !(id instanceof String s) || s.isBlank()))
            throw new IllegalArgumentException("Expected task IDs");
        return List.copyOf((List<String>)ids);
    }
}
