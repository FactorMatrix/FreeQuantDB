package org.freequantdb.interfaces.http;

import org.freequantdb.runtime.WorkbenchViews;
import org.freequantdb.infrastructure.easytier.EasyTierSeedAdmin;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.modules.planning.service.CatalogInspection;
import org.freequantdb.modules.planning.service.PackagePlans;
import org.freequantdb.modules.download.api.DownloadTaskApi;
import org.freequantdb.runtime.WorkerProcesses;

import org.freequantdb.modules.transfer.dto.ProviderRequest;
import org.freequantdb.modules.download.dto.TaskCommand;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import org.freequantdb.modules.validation.dto.CheckRequest;
import org.freequantdb.modules.query.service.WorkbenchQueries;
import org.springframework.web.bind.annotation.*;
import org.springframework.boot.web.server.WebServer;
import java.util.Collections;
import org.freequantdb.modules.workbench.service.CalendarCatalog;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.runtime.LocalRuntime;
import org.freequantdb.runtime.ResidentWorkbench;
import org.freequantdb.runtime.ResidentNetwork;
import org.freequantdb.security.GatewayLeases;
import org.freequantdb.security.GatewayPolicy;
import org.freequantdb.security.RequestAdmission;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.stereotype.Controller;

import java.io.IOException;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.NoSuchFileException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Locale;
import java.util.Set;

/** Authenticated workbench controller for one locked data root. */
@Controller
public final class GatewayHttp implements DisposableBean, org.freequantdb.runtime.WorkbenchListener {
    private final EasyTierSeedAdmin seedAdmin;
    private final AsyncOperations asyncOperations;
    private final CatalogInspection catalogInspection;
    private final PackagePlans packagePlans;
    private final DownloadTaskApi taskStorage;
    private final WorkbenchViews workbenchViews;
    private final WorkerProcesses workerProcesses;

    static final TypeReference<Map<String, Object>> OBJECT = new TypeReference<>() {};
    private final ObjectMapper json;
    private volatile ResidentWorkbench workbench;
    private record Reply(int status, Object value) {}

    public synchronized java.io.Closeable start(LocalRuntime.Root root, ResidentWorkbench owner, int port, boolean container) throws IOException {
        if (server != null) throw new IllegalStateException("HTTP listener already active");
        workbench = owner;
        try {
            listen(Path.of(root.path()),root.primary(),port,container,leases.token(32));
            publish(ProcessHandle.current().pid());
            return this::stopListener;
        } catch (IOException | RuntimeException failure) {
            stopListener();
            throw failure;
        }
    }
    private final GatewayPolicy access;
    private final RequestAdmission admission;
    private org.freequantdb.infrastructure.sqlite.WorkerRoot guard;
    private final CalendarCatalog calendars;
    private final GatewayLeases leases;
    private String leaseOwner;
    private GatewayEvents events;
    private String primary;
    private WebServer server;
    private Path dataDir;
    private String token;
    private byte[] published;
    private boolean container;

    public GatewayHttp(ObjectMapper json, GatewayPolicy access, CalendarCatalog calendars,
                       GatewayLeases leases, RequestAdmission admission,
            AsyncOperations asyncOperations,
            CatalogInspection catalogInspection,
            PackagePlans packagePlans,
            DownloadTaskApi taskStorage,
            WorkbenchViews workbenchViews,
            WorkerProcesses workerProcesses, EasyTierSeedAdmin seedAdmin) {
        this.seedAdmin = seedAdmin;
        this.asyncOperations = asyncOperations;
        this.catalogInspection = catalogInspection;
        this.packagePlans = packagePlans;
        this.taskStorage = taskStorage;
        this.workbenchViews = workbenchViews;
        this.workerProcesses = workerProcesses;
        this.admission = admission;
        this.leases = leases;
        this.json = json;

        this.access = access;
        this.calendars = calendars;
    }

    synchronized int listen(Path root, String primary, int port, boolean container, String token) throws IOException {
        if (server != null || token.isBlank()) throw new IllegalStateException("Invalid listener state");
        dataDir = root.toRealPath();
        guard = org.freequantdb.infrastructure.sqlite.WorkerRoot.forNativeSession(dataDir);
        this.token = token;
        this.primary = primary;
        this.container = container;
        leaseOwner = java.util.UUID.randomUUID().toString();
        leases.bind(leaseOwner);
        restoreUpgradeSessions();
        events = new GatewayEvents(leases, leaseOwner, json, this::gatewayMetadata);
        admission.open();
        server = WorkbenchServer.start(port, container, this, (request,response,chain) ->
                authorize((HttpServletRequest)request,(HttpServletResponse)response,chain));
        calendars.warm(dataDir);
        return server.getPort();
    }

    @Override
    public synchronized int boundPort() {
        return server == null ? 0 : server.getPort();
    }

    private String effectiveVersion() {
        ResidentWorkbench active = workbench;
        if (active != null) {
            try { return active.currentVersion(); }
            catch (RuntimeException ignored) {}
        }
        String impl = GatewayHttp.class.getPackage().getImplementationVersion();
        return impl != null && !impl.isBlank() ? impl : null;
    }

    private Map<String, Object> gatewayMetadata() {
        ResidentWorkbench active = workbench;
        if (active == null) return Map.of();
        var meta = new LinkedHashMap<String, Object>();
        String version = effectiveVersion();
        if (version != null) meta.put("version", version);
        meta.put("auto_seed", active.autoSeedEnabled());
        meta.put("update", active.upgradeHint());
        return meta;
    }

    private void persistUpgradeSessions() {
        if (leaseOwner == null || guard == null) return;
        try {
            Map<String, Long> exported = leases.exportBrowsers(leaseOwner);
            if (exported.isEmpty()) return;
            Path file = LocalFileEvidence.checked(guard.checked(), ".state/state/upgrade-sessions.json");
            Files.createDirectories(file.getParent());
            byte[] record = json.writeValueAsBytes(Map.of(
                    "saved_at_ms", System.currentTimeMillis(),
                    "sessions", exported));
            Path temp = Files.getFileStore(file.getParent()).supportsFileAttributeView("posix")
                    ? Files.createTempFile(file.getParent(), ".upgrade-sessions-", ".tmp",
                            PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")))
                    : Files.createTempFile(file.getParent(), ".upgrade-sessions-", ".tmp");
            try {
                Files.write(temp, record, java.nio.file.StandardOpenOption.WRITE, java.nio.file.LinkOption.NOFOLLOW_LINKS);
                Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } finally {
                Files.deleteIfExists(temp);
            }
        } catch (IOException | RuntimeException ignored) {
            /* Session handoff is best-effort and must never block upgrade or shutdown. */
        }
    }

    private void restoreUpgradeSessions() {
        if (leaseOwner == null || guard == null) return;
        try {
            Path file = LocalFileEvidence.checked(guard.checked(), ".state/state/upgrade-sessions.json");
            if (!Files.isRegularFile(file, java.nio.file.LinkOption.NOFOLLOW_LINKS)) return;
            byte[] bytes = Files.readAllBytes(file);
            Files.deleteIfExists(file);
            Map<String, Object> doc = json.readValue(bytes, OBJECT);
            if (doc == null) return;
            long savedAt = doc.get("saved_at_ms") instanceof Number n ? n.longValue() : 0L;
            long elapsed = System.currentTimeMillis() - savedAt;
            if (savedAt <= 0 || elapsed < 0 || elapsed > 20L * 60L * 1000L) return;
            if (!(doc.get("sessions") instanceof Map<?, ?> rawSessions)) return;
            var adjusted = new LinkedHashMap<String, Long>();
            for (var entry : rawSessions.entrySet()) {
                if (entry.getKey() instanceof String digest && entry.getValue() instanceof Number rem) {
                    long left = rem.longValue() - elapsed;
                    if (left > 0) adjusted.put(digest, left);
                }
            }
            if (!adjusted.isEmpty()) leases.importBrowsers(leaseOwner, adjusted);
        } catch (IOException | RuntimeException ignored) {
            /* Ignore malformed or inaccessible handoff state. */
        }
    }

    private String publish(long pid) throws IOException {
        if (pid < 1) throw new IllegalArgumentException("Invalid worker PID");
        Path file = LocalFileEvidence.checked(guard.checked(),".state/state/service.json");
        String url = "http://127.0.0.1:" + server.getPort();
        byte[] record = json.writeValueAsBytes(Map.of("url",url,"pid",pid,"token",token));
        Path directory = file.getParent();
        Path temporary = Files.getFileStore(directory).supportsFileAttributeView("posix")
                ? Files.createTempFile(directory,".service-", ".tmp",
                        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")))
                : Files.createTempFile(directory,".service-", ".tmp");
        try {
            Files.write(temporary,record,java.nio.file.StandardOpenOption.WRITE,java.nio.file.LinkOption.NOFOLLOW_LINKS);
            guard.checked();
            Files.move(temporary,file,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
            published = record;
            return url;
        } finally {
            if (guard.available()) Files.deleteIfExists(temporary);
        }
    }

    private void withdraw() {
        if (published == null) return;
        try {
            Path file = LocalFileEvidence.checked(guard.checked(),".state/state/service.json");
            if (Files.size(file) == published.length && MessageDigest.isEqual(published,Files.readAllBytes(file))) {
                guard.checked();
                Files.deleteIfExists(file);
            }
        } catch (NoSuchFileException absent) {
            // An administrator may already have removed the registration.
        } catch (IOException | IllegalArgumentException error) {
            System.err.println("Cannot withdraw workbench registration: " + error.getMessage());
        } finally {
            published = null;
        }
    }

    @Override public void destroy() { stopListener(); }

    private synchronized void stopListener() {
        if (events != null) {
            admission.stopAccepting();
            events.close();
            if (workbench != null && workbench.isUpgradeInProgress()) {
                persistUpgradeSessions();
            }
            leases.release(leaseOwner);
            admission.drain();
            events = null;
        }
        if (server != null) {
            withdraw();
            server.stop();
            server.destroy();
            server = null;
            workbench = null;
        }
    }

    private void authorize(HttpServletRequest request, HttpServletResponse x, FilterChain chain)
            throws IOException, ServletException {
        boolean entered = false;
        try {
            GatewayContent.headers(x);
            x.setHeader("X-FQDB-Protocol-Version",
                    Integer.toString(org.freequantdb.common.BuildMetadata.protocolVersion()));
            String path = request.getRequestURI();
            String host = request.getHeader("Host");
            boolean secure = request.isSecure() || access.httpsProxy(host);
            var authority = URI.create((secure ? "https://" : "http://") + host);
            if (host == null || !host.equals(authority.getRawAuthority()) || authority.getUserInfo() != null)
                throw new IllegalArgumentException("Invalid Host header");
            request.setAttribute("fqdb.secure", secure);
            String cookie = "fqdb_" + (authority.getPort() == -1 ? (secure ? 443 : 80) : authority.getPort());
            boolean owner = owner(request);
            boolean authenticated = owner || browser(request, cookie);
            request.setAttribute("fqdb.owner", owner);
            boolean forwarded = Collections.list(request.getHeaderNames()).stream().map(s -> s.toLowerCase(Locale.ROOT))
                    .anyMatch(s -> Set.of("via", "forwarded", "x-real-ip").contains(s) || s.startsWith("x-forwarded-"));
            var gate = access.authorize(new GatewayPolicy.Request(path, authority.getHost(),
                    authority.toString(), request.getHeader("Origin"),
                    request.getHeader("Sec-Fetch-Site"), request.getRemoteAddr(), forwarded, container, authenticated));
            if (gate.status() != 200) {
                respond(request, x, new Reply(gate.status(), gate.body()));
                return;
            }
            if (workbench == null || !admission.enter()) {
                respond(request,x, new Reply(503, Map.of("error", "worker_stopping", "retryable", true)));
                return;
            }
            entered = true;
            if (gate.checkRoot()) {
                try {
                    boolean readOnly = ("GET".equals(request.getMethod()) || "HEAD".equals(request.getMethod()))
                            && !"/healthz".equals(path);
                    if (readOnly) guard.checkedRecently(2_000_000_000L);
                    else guard.checked();
                }
                catch (IllegalArgumentException unavailable) {
                    respond(request,x,new Reply(503,Map.of("error",unavailable.getMessage(),"type","DataRootUnavailable")));
                    return;
                }
            }
            if (gate.needsGateway()
                    && !leases.available(leaseOwner)) {
                respond(request,x,new Reply(403,Map.of("error","管理界面未开启，请运行 fqdb gateway")));
                return;
            }
            request.setAttribute("fqdb.access",gate);
            request.setAttribute("fqdb.cookie",cookie);
            request.setAttribute("fqdb.authenticated",authenticated);
            // Executors owned by the parent context can outlive this servlet context.
            var thread = Thread.currentThread();
            var loader = thread.getContextClassLoader();
            try {
                thread.setContextClassLoader(getClass().getClassLoader());
                var bounded = BoundedRequest.check(request);
                if (bounded == null) {
                    respond(request,x,new Reply(413, Map.of("error","Request body exceeds 2 MiB")));
                    return;
                }
                chain.doFilter(bounded,x);
            } finally {
                thread.setContextClassLoader(loader);
            }
        } catch (IllegalArgumentException invalid) {
            if (!x.isCommitted()) respond(request,x,new Reply(400, Map.of("error","Invalid request")));
        } finally {
            if (entered) admission.leave();
        }
    }

    @ExceptionHandler({org.springframework.http.converter.HttpMessageNotReadableException.class,
            org.springframework.web.bind.MethodArgumentNotValidException.class})
    void invalidBody(HttpServletRequest request, HttpServletResponse x) throws IOException {
        respond(request,x,new Reply(400,Map.of("error","Invalid request body")));
    }

    @ExceptionHandler(IllegalArgumentException.class)
    void badRequest(HttpServletRequest request, HttpServletResponse x, IllegalArgumentException error) throws IOException {
        respond(request,x,new Reply(400,Map.of("error",String.valueOf(error.getMessage()))));
    }

    @ExceptionHandler({org.freequantdb.common.StorageException.class, java.util.concurrent.RejectedExecutionException.class})
    void unavailable(HttpServletRequest request, HttpServletResponse x, RuntimeException error) throws IOException {
        error.printStackTrace(System.err);
        respond(request,x,new Reply(503,Map.of("error","Service temporarily unavailable")));
    }

    @ExceptionHandler(IllegalStateException.class)
    void conflict(HttpServletRequest request, HttpServletResponse x, IllegalStateException error) throws IOException {
        respond(request,x,new Reply(409,Map.of("error",String.valueOf(error.getMessage()))));
    }

    @ExceptionHandler(RuntimeException.class)
    void internalError(HttpServletRequest request, HttpServletResponse x, RuntimeException error) throws IOException {
        error.printStackTrace(System.err);
        respond(request,x,new Reply(500,Map.of("error","Workbench request failed")));
    }

    @PostMapping("/api/action/provider_start")
    @ResponseBody
    public Object startProvider(@Valid @RequestBody ProviderRequest request) {
        return workbench.startProvider(request);
    }

    public record StopProviderRequest(
            @jakarta.validation.constraints.Positive
            @com.fasterxml.jackson.annotation.JsonProperty("parent_pid") Long parentPid) {}

    @PostMapping("/api/action/provider_stop")
    @ResponseBody
    public Object stopProvider(@Valid @RequestBody StopProviderRequest request) {
        return workbench.stopProvider(request.parentPid());
    }

    @PostMapping("/api/action/check")
    @ResponseBody
    public Object check(@Valid @RequestBody CheckRequest scope) throws IOException {
        return workbench.check(scope);
    }

    public record RepairRequest(@NotNull Map<String,Object> report,
                                @com.fasterxml.jackson.annotation.JsonProperty("dry_run") Boolean dryRun) {}

    @PostMapping("/api/action/repair")
    @ResponseBody
    public Object repair(@Valid @RequestBody RepairRequest request) throws IOException {
        return workbench.repair(request.report(), !Boolean.FALSE.equals(request.dryRun()));
    }

    @PostMapping("/api/action/task")
    @ResponseBody
    public Object control(@Valid @RequestBody TaskCommand command) {
        return workbench.control(command);
    }

    private boolean owner(HttpServletRequest request) {
        String auth = request.getHeader("Authorization");
        return auth != null && auth.startsWith("Bearer ") && MessageDigest.isEqual(
                token.getBytes(StandardCharsets.UTF_8), auth.substring(7).getBytes(StandardCharsets.UTF_8));
    }

    private boolean browser(HttpServletRequest request, String name) {
        if (request.getHeader("Authorization") != null || request.getCookies() == null) return false;
        for (var cookie : request.getCookies())
            if (cookie.getName().equals(name) && leases.authenticated(leaseOwner, cookie.getValue())) return true;
        return false;
    }

    @RequestMapping(path="/**", method={RequestMethod.GET,RequestMethod.HEAD,RequestMethod.POST})
    public void route(HttpServletRequest request, HttpServletResponse x) throws IOException {
        String path = request.getRequestURI();
        String cookie = (String)request.getAttribute("fqdb.cookie");
        boolean authenticated = Boolean.TRUE.equals(request.getAttribute("fqdb.authenticated"));
        var gate = (GatewayPolicy.Access)request.getAttribute("fqdb.access");
        var params = parameters(request.getQueryString());
        String method = request.getMethod();
        if (method.equals("GET") || method.equals("HEAD")) {
            if (path.equals("/healthz")) {
                guard.checked();
                respond(request,x,new Reply(200,Map.of("pid",ProcessHandle.current().pid())));
            } else if (path.equals("/")) {
                String session = (String) params.getOrDefault("session", "");
                if (!authenticated || params.containsKey("session")) {
                    String credential = method.equals("GET") ? leases.exchange(leaseOwner,session) : null;
                    if (credential == null && !authenticated) {
                        String command = (container ? "docker compose exec fqdb " : "") + "fqdb gateway --url-only";
                        GatewayContent.text(request,x,401,"text/plain; charset=utf-8",
                                "请运行 " + command + " 获取一次性管理链接。");
                        return;
                    }
                    if (credential != null)
                        x.setHeader("Set-Cookie", cookie + "=" + credential + "; Path=/; HttpOnly; SameSite=Strict"
                                + (Boolean.TRUE.equals(request.getAttribute("fqdb.secure")) ? "; Secure" : ""));
                    x.setHeader("Location","/");
                    x.setStatus(303);
                    return;
                }
                GatewayContent.file(request, x, "index.html", false);
            } else if (path.startsWith("/static/")) {
                GatewayContent.file(request, x, path.substring(8), true);
            } else if (path.equals("/api/health")) {
                var health = new LinkedHashMap<String,Object>();
                health.put("data_dir", dataDir.toString());
                health.put("status", "running");
                health.put("pid", ProcessHandle.current().pid());
                health.put("container", container);
                health.put("protocol_version", org.freequantdb.common.BuildMetadata.protocolVersion());
                String version = effectiveVersion();
                if (version != null && !version.isBlank()) health.put("version", version);
                respond(request,x,new Reply(200,health));
            } else if (path.equals("/api/reports")) {
                var db = LocalFileEvidence.checked(dataDir,".state/state/index.sqlite3");
                var reports = taskStorage.storageReports(Map.of("path",db.toString()));
                respond(request,x,new Reply(200,reports));
            } else if (path.equals("/api/logs")) {
                var logs = workerProcesses.workerLogs(Map.of("root",dataDir.toString(),"foreground",true));
                respond(request,x,new Reply(200,logs));
            } else if (path.equals("/api/status")) {
                respond(request,x,new Reply(200,workbench.status()));
            } else if (path.equals("/api/console/coverage")) {
                try {
                    respond(request,x, new Reply(200, calendars.read(dataDir, params)));
                } catch (NoSuchFileException error) {
                    respond(request,x, new Reply(404, Map.of("error", "数据集目录中没有该范围。")));
                } catch (IOException error) {
                    respond(request,x, new Reply(503, Map.of("error", "目录暂时无法读取，请稍后重试。")));
                }
            } else if (path.startsWith("/api/console/")) {
                String name = path.substring(13);
                if (name.equals("layout")) {
                    respond(request, x, new Reply(200, workbench.layout(gate.management())));
                    return;
                }
                if (name.equals("features") || name.equals("settings")) {
                    var result = new LinkedHashMap<String,Object>(gate.capabilities(
                            "Linux".equalsIgnoreCase(System.getProperty("os.name"))));
                    if (seedControlSocket() != null) result.put("easytier_can_manage_seed", true);
                    if (name.equals("settings")) result.putAll(json.convertValue(workbench.settings(),OBJECT));
                    respond(request,x,new Reply(200,result));
                    return;
                }
                respond(request, x, console(name, params));
            } else if (path.startsWith("/api/gateway/")) {
                if (!method.equals("GET") || !events.attach(request,x,path.substring(13)))
                    respond(request,x,new Reply(410, Map.of("error","Gateway session has ended")));
            } else {
                respond(request,x, new Reply(404, Map.of("detail", "Not Found")));
            }
            return;
        }
        if (method.equals("POST")) {
            Map<String, Object> body;
            try {
                body = json.readValue(request.getInputStream(), OBJECT);
                if (body == null) throw new IllegalArgumentException();
            } catch (IOException | IllegalArgumentException e) {
                respond(request,x, new Reply(422, Map.of("detail", "Expected a JSON object")));
                return;
            }
            if (path.startsWith("/api/action/")) {
                String name = path.substring(12);
                if ("overview_refresh".equals(name)
                        && !Set.of("scope", "scopes", "granularity", "granularities").containsAll(body.keySet()))
                    throw new IllegalArgumentException("校验本地数据仅支持 scope、scopes、granularity 和 granularities 参数。");
                Object value = switch (name) {
                    case "gateway_open" -> {
                        boolean isOwner = Boolean.TRUE.equals(request.getAttribute("fqdb.owner"));
                        long ttlSeconds = isOwner && body.get("ttl_seconds") instanceof Number n
                                ? Math.max(30L, Math.min(3600L, n.longValue())) : 30L;
                        var opened = leases.open(leaseOwner, isOwner, ttlSeconds);
                        var map = json.convertValue(opened, OBJECT);
                        String version = effectiveVersion();
                        if (version != null && !version.isBlank()) map.put("version", version);
                        map.put("auto_seed", workbench.autoSeedEnabled());
                        map.put("update", workbench.upgradeHint());
                        yield map;
                    }
                    case "gateway_heartbeat" -> {
                        var hb = leases.heartbeat(leaseOwner, sessionId(body), Boolean.TRUE.equals(body.get("browser")));
                        var map = new LinkedHashMap<String, Object>();
                        map.put("session_id", hb.id());
                        map.put("active", hb.active());
                        if (hb.browserSeen() != null) map.put("browser_seen", hb.browserSeen());
                        String version = effectiveVersion();
                        if (version != null && !version.isBlank()) map.put("version", version);
                        map.put("auto_seed", workbench.autoSeedEnabled());
                        map.put("update", workbench.upgradeHint());
                        yield map;
                    }
                    case "gateway_close" -> leases.close(leaseOwner, sessionId(body),
                            body.get("grace") instanceof Number grace ? grace : null);
                    case "storage_list", "storage_switch" -> {
                        if (!body.keySet().equals(Set.of("path"))) throw new IllegalArgumentException("文件夹操作或参数无效。");
                        yield workbench.storage("storage_list".equals(name), body.get("path"));
                    }
                    case "storage_choose", "storage_open" -> {
                        if (!body.isEmpty()) throw new IllegalArgumentException("文件夹操作无需额外参数。");
                        yield workbench.desktop("storage_choose".equals(name));
                    }
                    default -> action(name, body);
                };
                if ("overview_refresh".equals(name)) calendars.invalidate();
                if ("upgrade_start".equals(name) && value instanceof Map<?,?> started && Boolean.TRUE.equals(started.get("started"))) {
                    persistUpgradeSessions();
                }
                boolean stopping = "shutdown".equals(name)
                        || ("upgrade_start".equals(name) && value instanceof Map<?,?> result && Boolean.TRUE.equals(result.get("restarting")))
                        || ("storage_switch".equals(name) && value instanceof Map<?,?> result && result.get("url") != null);
                if (stopping) admission.stopAccepting();
                try {
                    respond(request, x, new Reply(200, value));
                    if (stopping) x.flushBuffer();
                } finally {
                    if (stopping) workbench.shutdown();
                }
                return;
            }
            if (path.equals("/api/console/plan")) {
                var result = asyncOperations.await(packagePlans.workbenchPlan(Map.of("root",dataDir.toString(),
                        "primary",primary,"readonly",true,"authorized",List.of(),"body",body)));
                respond(request,x,new Reply(200,result.get("value")));
                return;
            }
            if (path.equals("/api/query")) {
                body.put("patternOverrides",Map.of());
                if (!body.containsKey("limit")) body.put("limit",100);
                if (!body.containsKey("offset")) body.put("offset",0);
                if (!body.containsKey("export")) body.put("export",false);
                var result = asyncOperations.await(catalogInspection.workbenchQuery(Map.of("root",dataDir.toString(),
                        "primary",primary,"readonly",true,"authorized",List.of(),"query",body)));
                if (Boolean.TRUE.equals(body.get("export"))) {
                    x.setHeader("Content-Disposition", "attachment; filename=\"data.csv\"");
                    x.setContentType("text/csv; charset=utf-8");
                    var writer = new java.io.BufferedWriter(new java.io.OutputStreamWriter(
                            x.getOutputStream(), StandardCharsets.UTF_8));
                    ((WorkbenchQueries.CsvPage) result.get("value")).writeTo(writer);
                    writer.flush();
                } else respond(request,x,new Reply(200,result.get("value")));
                return;
            }
        }
        respond(request,x, new Reply(404, Map.of("detail", "Not Found")));
    }

    private static String sessionId(Map<String,Object> body) {
        if (body.get("session_id") instanceof String id && !id.isBlank()) return id;
        throw new IllegalArgumentException("Missing browser session");
    }

    private void respond(HttpServletRequest request, HttpServletResponse x, Reply result) throws IOException {
        GatewayContent.bytes(request,x, result.status(), "application/json", json.writeValueAsBytes(result.value()), true);
    }

    private Object transferView(String name, Map<String,Object> params, Map<String,Object> context) throws IOException {
        Path root = guard.checkedRecently(2_000_000_000L);
        if (name.equals("tasks")) {
            context.put("path", root.resolve(".state").resolve("state").resolve("index.sqlite3").toString());
            context.put("filters",params);
            return workbenchViews.tasks(context);
        }
        String scope = org.freequantdb.modules.catalog.model.CatalogManifest.requireScope(params);
        context.put("root",root.toString());
        context.put("primary",primary);
        context.put("readonly",true);
        context.put("scope",scope);
        if (name.equals("schema")) {
            var dataset = (Map<?, ?>) asyncOperations.await(catalogInspection.workbenchDataset(context)).get("value");
            return dataset.get("schema_definition");
        }
        return (name.equals("dataset") ? asyncOperations.await(catalogInspection.workbenchDataset(context)) : asyncOperations.await(catalogInspection.workbenchInstruments(context))).get("value");
    }

    private static Map<String, Object> parameters(String value) {
        var out = new LinkedHashMap<String, Object>();
        if (value != null) for (String pair : value.split("&")) {
            String[] parts = pair.split("=", 2);
            out.put(URLDecoder.decode(parts[0], StandardCharsets.UTF_8),
                    parts.length == 2 ? URLDecoder.decode(parts[1], StandardCharsets.UTF_8) : "");
        }
        return out;
    }

    private static boolean flag(Map<String,Object> params, String key, boolean fallback) {
        if (!params.containsKey(key)) return fallback;
        return switch (String.valueOf(params.get(key))) {
            case "true" -> true;
            case "false" -> false;
            default -> throw new IllegalArgumentException("Invalid boolean: " + key);
        };
    }

    private Reply console(String name, Map<String,Object> params) throws IOException {
        return switch (name) {
            case "runtime" -> new Reply(200, workbench.runtimeView());
            case "upload_peers" -> new Reply(200, workbench.uploadPeers());
            case "tasks", "dataset", "instruments", "schema" -> new Reply(200, transferView(name, params, workbench.context()));
            case "summary", "overview_status" -> new Reply(200, workbench.overview("summary".equals(name),
                    flag(params, "activity", false), flag(params, "include_runtime", true),
                    (String) params.get("generation")));
            case "coverage_downloads" -> new Reply(200, workbench.activity(flag(params, "activity", false)));
            case "browse", "audit" -> new Reply(200, workbench.browse(params));
            case "package" -> new Reply(200, workbench.packageDetails((String) params.get("catalog_path")));
            case "upgrade" -> new Reply(200, workbench.upgradeStatus());
            default -> new Reply(404, Map.of("detail", "Not Found"));
        };
    }

    private Object action(String name, Map<String,Object> body) {
        return switch (name) {
            case "shutdown" -> Map.of("status", "stopping");
            case "overview_refresh" -> workbench.overviewRefresh(body);
            case "transfer_states" -> workbench.transferStates(body);
            case "scan_supply_peers" -> workbench.scanSupplyPeers(body);
            case "task_history_remove" -> workbench.historyRemove(ResidentWorkbench.taskIds(body).get(0));
            case "task_history_clear" -> workbench.historyClear();
            case "sync" -> workbench.enqueue(ResidentWorkbench.Download.RANGE, body);
            case "download_package" -> workbench.enqueue(ResidentWorkbench.Download.PACKAGE, body);
            case "sdk_download" -> workbench.enqueue(ResidentWorkbench.Download.SDK, body);
            case "register" -> workbench.register(body);
            case "subscribe" -> workbench.subscribe(body);
            case "unsubscribe" -> workbench.unsubscribe(body);
            case "plan" -> workbench.plan(body);
            case "catalog_refresh" -> workbench.catalogRefresh(body);
            case "catalog_import" -> workbench.catalogImport(body);
            case "catalog_verify_hash" -> workbench.verifyHash((String) body.get("catalog_path"));
            case "catalog_check" -> workbench.inspect(body, true);
            case "catalog_scan" -> workbench.inspect(body, false);
            case "local_delete_preview" -> workbench.removeLocal(body, true);
            case "local_delete" -> workbench.removeLocal(body, false);
            case "source" -> workbench.source(body);
            case "catalog_source_save" -> workbench.editSource(body, false);
            case "source_remove" -> workbench.editSource(body, true);
            case "jobs" -> workbench.jobs(body);
            case "job_cancel" -> workbench.jobCancel(body);
            case "job_status" -> workbench.jobStatus(body);
            case "job_submit" -> workbench.jobSubmit(body);
            case "catalog_source_test" -> workbench.catalogSourceTest(body);
            case "catalog_describe" -> workbench.catalogDescribe(body);
            case "peers_list" -> workbench.peer(true, ResidentWorkbench.PeerChange.LIST, body);
            case "peers_add" -> workbench.peer(true, ResidentWorkbench.PeerChange.SET, body);
            case "peers_enable" -> workbench.peer(true, ResidentWorkbench.PeerChange.ENABLE, body);
            case "peers_remove" -> workbench.peer(true, ResidentWorkbench.PeerChange.REMOVE, body);
            case "priority_list" -> workbench.peer(false, ResidentWorkbench.PeerChange.LIST, body);
            case "priority_set" -> workbench.peer(false, ResidentWorkbench.PeerChange.SET, body);
            case "priority_remove" -> workbench.peer(false, ResidentWorkbench.PeerChange.REMOVE, body);
            case "priority_enable" -> workbench.peer(false, ResidentWorkbench.PeerChange.ENABLE, body);
            case "settings" -> workbench.configure(body);
            case "execution_test" -> workbench.executionTest(body);
            case "execution_install_worker" -> workbench.executionInstallWorker(body);
            case "upgrade_check" -> workbench.upgradeCheck(true);
            case "upgrade_settings" -> workbench.upgradeSettings(body);
            case "upgrade_start" -> workbench.upgradeStart(body, server.getPort());
            case "easytier_network_list" -> workbench.network().networkList(body);
            case "easytier_network_get" -> workbench.network().networkGet(body);
            case "easytier_network_save" -> workbench.network().networkSave(body);
            case "easytier_profile_get" -> workbench.network().profile(body, false);
            case "easytier_profile_save" -> workbench.network().profile(body, true);
            case "easytier_client_profile_get" -> workbench.network().clientProfileGet(body);
            case "easytier_client_profile_save" -> workbench.network().clientProfileSave(body);
            case "easytier_client_profile_remove" -> workbench.network().clientProfileRemove(body);
            case "easytier_client_profiles" -> workbench.network().clientProfiles(body);
            case "easytier_public_status" -> workbench.network().publicStatus(body);
            case "easytier_public_set" -> workbench.network().publicSet(body);
            case "easytier_public_refresh" -> workbench.network().publicRefresh(body);
            case "easytier_seed_status" -> seedControl(Map.of("action", "status"));
            case "easytier_seed_set" -> {
                if (!(body.get("enabled") instanceof Boolean enabled)) {
                    throw new IllegalArgumentException("Missing boolean enabled");
                }
                yield seedControl(Map.of("action", "set", "enabled", enabled));
            }
            case "easytier_host_shared_auth" -> workbench.network().invitation(body, true);
            case "easytier_host_invite" -> workbench.network().invitation(body, false);
            case "easytier_host_status" -> workbench.network().hostStatus(body);
            case "easytier_host_start" -> workbench.network().host(body, true, workbench.networkSession(true));
            case "easytier_host_stop" -> workbench.network().host(body, false, workbench.networkSession(false));
            case "easytier_host_credential_issue" -> workbench.network().credential(body, ResidentNetwork.Credential.ISSUE);
            case "easytier_host_credential_list" -> workbench.network().credential(body, ResidentNetwork.Credential.LIST);
            case "easytier_host_credential_revoke" -> workbench.network().credential(body, ResidentNetwork.Credential.REVOKE);
            default -> throw new IllegalArgumentException("Unknown action: " + name);
        };
    }

    private static Path seedControlSocket() {
        String raw = System.getenv("FQDB_EASYTIER_ADMIN_SOCKET");
        if (raw == null || raw.isBlank()) return null;
        Path path = Path.of(raw.strip());
        return Files.exists(path) ? path : null;
    }

    private Object seedControl(Map<String, Object> request) {
        Path socket = seedControlSocket();
        if (socket == null) throw new IllegalStateException("当前容器未接入组网做种控制。");
        return seedAdmin.workbench(socket, request);
    }
}
