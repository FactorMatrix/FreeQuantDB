package org.freequantdb.core.gateway;

import org.freequantdb.interfaces.http.GatewayContent;

import org.freequantdb.security.GatewayPolicy;
import org.freequantdb.security.GatewayLeases;
import org.freequantdb.security.RequestAdmission;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.freequantdb.core.catalog.CalendarCatalog;
import org.freequantdb.core.catalog.CatalogLocation;
import org.freequantdb.core.runtime.LocalRuntime;
import org.freequantdb.core.storage.LocalFileEvidence;
import org.springframework.beans.factory.ObjectProvider;
import org.freequantdb.core.management.ManagementDomain;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.stereotype.Controller;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.NoSuchFileException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** The public worker listener. Only named native operations may cross the private worker pipe. */
@Controller
public final class GatewayHttp implements ManagementDomain, DisposableBean {
    static final TypeReference<Map<String, Object>> OBJECT = new TypeReference<>() {};
    private final ObjectMapper json;
    private final NativeBridge bridge;
    private final GatewayPolicy access;
    private final RequestAdmission admission;
    private org.freequantdb.core.storage.WorkerRoot guard;
    private Object patternOverrides;
    private final CalendarCatalog calendars;
    private final GatewayLeases leases;
    private String leaseOwner;
    private final ObjectProvider<LocalRuntime> runtime;
    private String primary;
    private HttpServer server;
    private ExecutorService requests;
    private Path assets;
    private Path dataDir;
    private String token;
    private byte[] published;
    private boolean container;
    private List<?> seedPeers;

    public GatewayHttp(ObjectMapper json, NativeBridge bridge, GatewayPolicy access, CalendarCatalog calendars,
                       GatewayLeases leases, RequestAdmission admission, ObjectProvider<LocalRuntime> runtime) {
        this.admission = admission;
        this.runtime = runtime;
        this.leases = leases;
        this.json = json;
        this.bridge = bridge;
        this.access = access;
        this.calendars = calendars;
    }

    @Override public Set<String> operations() { return Set.of("http.listen", "http.ready", "http.stop"); }

    @Override public synchronized Object handle(String operation, Map<String, Object> args) {
        if (operation.equals("http.ready")) {
            if (server == null || !guard.managed()) throw new IllegalStateException("No managed workbench listener");
            try { return publish(((Number)args.get("pid")).longValue()); }
            catch (IOException error) { throw new IllegalArgumentException("Cannot register workbench endpoint",error); }
        }
        if (operation.equals("http.stop")) {
            stopListener();
            return true;
        }
        if (server != null) throw new IllegalStateException("HTTP listener already active");
        try {
            assets = Path.of((String) args.get("assets")).toRealPath();
            dataDir = Path.of((String) args.get("dataDir")).toRealPath();
            guard = org.freequantdb.core.storage.WorkerRoot.forNativeSession(dataDir);
            patternOverrides = args.get("patternOverrides");
            token = (String) args.get("token");
            if (token == null) token = leases.token(32);
            if (token.isBlank()) throw new IllegalArgumentException("Empty workbench token");
            primary = (String)args.getOrDefault("primary",CatalogLocation.root(CatalogLocation.defaultSource()));
            leaseOwner = (String)args.getOrDefault("leaseOwner",java.util.UUID.randomUUID().toString());
            container = Boolean.TRUE.equals(args.get("container"));
            seedPeers = (List<?>) args.get("seedPeers");
            // Send headers and the first body bytes promptly on a persistent client connection.
            System.getProperties().putIfAbsent("sun.net.httpserver.nodelay", "true");
            server = HttpServer.create(new InetSocketAddress(container ? "0.0.0.0" : "127.0.0.1",
                    ((Number) args.get("port")).intValue()), 128);
        } catch (IOException e) {
            throw new IllegalArgumentException("Cannot start workbench listener: " + e.getMessage(), e);
        }
        requests = new ThreadPoolExecutor(2, 64, 60, TimeUnit.SECONDS, new SynchronousQueue<>(), r -> {
            Thread thread = new Thread(r, "fqdb-http");
            thread.setDaemon(true);
            return thread;
        }, new ThreadPoolExecutor.CallerRunsPolicy());
        server.setExecutor(requests);
        server.createContext("/", this::serve);
        leases.bind(leaseOwner,Boolean.TRUE.equals(args.get("resident")),Boolean.TRUE.equals(args.get("resumeBackground")));
        admission.open();
        server.start();
        calendars.warm(dataDir);
        return Map.of("port", server.getAddress().getPort(), "token",token);
    }

    // Called on the private management channel only after the worker and BT listener are ready.
    private String publish(long pid) throws IOException {
        if (pid < 1) throw new IllegalArgumentException("Invalid worker PID");
        Path file = LocalFileEvidence.checked(guard.checked(),".state/state/service.json");
        String url = "http://127.0.0.1:" + server.getAddress().getPort();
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
        if (server != null) {
            admission.drain();
            withdraw();
            server.stop(1);
            leases.release(leaseOwner);
            server = null;
        }
        if (requests != null) {
            requests.shutdown();
            try {
                if (!requests.awaitTermination(2, TimeUnit.SECONDS)) requests.shutdownNow();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                requests.shutdownNow();
            }
            requests = null;
        }
    }

    private void serve(HttpExchange exchange) {
        boolean entered = false;
        try (exchange) {
            var headers = exchange.getRequestHeaders();
            String path = exchange.getRequestURI().getPath();
            var authority = URI.create("http://" + headers.getFirst("Host"));
            String cookie = "fqdb_" + (authority.getPort() == -1 ? 80 : authority.getPort());
            boolean authenticated = authenticated(exchange, cookie);
            var facts = new HashMap<String, Object>();
            facts.put("path", path);
            facts.put("host", authority.getHost());
            facts.put("base", "http://" + authority.getRawAuthority());
            facts.put("origin", headers.getFirst("Origin"));
            facts.put("fetchSite", headers.getFirst("Sec-Fetch-Site"));
            var peer = exchange.getRemoteAddress().getAddress();
            facts.put("peer", peer.isLoopbackAddress() && peer.getAddress().length == 16 ? "::1" : peer.getHostAddress());
            facts.put("forwarded", headers.keySet().stream().map(String::toLowerCase)
                    .anyMatch(s -> Set.of("via", "forwarded", "x-real-ip").contains(s) || s.startsWith("x-forwarded-")));
            facts.put("container", container);
            facts.put("authenticated", authenticated);
            facts.put("seedPeers", seedPeers);
            var gate = (Map<?, ?>) access.handle("gateway.access", facts);
            int status = (int) gate.get("status");
            if (status != 200) {
                respond(exchange, new NativeBridge.Reply(status, gate.get("body")));
                return;
            }
            if (!bridge.connected() || !admission.enter()) {
                respondQuietly(exchange, new NativeBridge.Reply(503, Map.of("error", "worker_stopping", "retryable", true)));
                return;
            }
            entered = true;
            if (Boolean.TRUE.equals(gate.get("checkRoot"))) {
                try { guard.checked(); }
                catch (IllegalArgumentException unavailable) {
                    respond(exchange,new NativeBridge.Reply(503,Map.of("error",unavailable.getMessage(),"type","DataRootUnavailable")));
                    return;
                }
            }
            if (Boolean.TRUE.equals(gate.get("needsGateway"))
                    && !Boolean.TRUE.equals(leases.browser(leaseOwner,"available",Map.of()))) {
                respond(exchange,new NativeBridge.Reply(403,Map.of("error","管理界面未开启，请运行 fqdb gateway")));
                return;
            }
            GatewayContent.headers(exchange, path);
            try {
                route(exchange, path, cookie, authenticated, gate);
            } catch (IllegalArgumentException e) {
                respond(exchange, new NativeBridge.Reply(400, Map.of("error", String.valueOf(e.getMessage()))));
            }
        } catch (IOException | IllegalArgumentException e) {
            // Disconnected browsers release their native request lease in the same way as completed responses.
        } finally {
            if (entered) admission.leave();
        }
    }

    private boolean authenticated(HttpExchange exchange, String name) {
        String supplied = exchange.getRequestHeaders().getFirst("Authorization");
        if (supplied != null && supplied.startsWith("Bearer ")) supplied = supplied.substring(7);
        if (supplied == null || supplied.isEmpty()) {
            for (String line : exchange.getRequestHeaders().getOrDefault("Cookie", List.of())) {
                for (String part : line.split(";")) {
                    String item = part.strip();
                    if (item.startsWith(name + "=")) supplied = item.substring(name.length() + 1);
                }
            }
        }
        return supplied != null && MessageDigest.isEqual(token.getBytes(StandardCharsets.UTF_8),
                supplied.getBytes(StandardCharsets.UTF_8));
    }

    private void route(HttpExchange x, String path, String cookie, boolean authenticated, Map<?, ?> gate) throws IOException {
        var params = parameters(x.getRequestURI().getRawQuery());
        String method = x.getRequestMethod();
        if (method.equals("GET") || method.equals("HEAD")) {
            if (path.equals("/")) {
                String session = (String) params.getOrDefault("session", "");
                if (container && !authenticated && !Boolean.TRUE.equals(leases.browser(leaseOwner,"claim",Map.of("id",session)))) {
                    GatewayContent.text(x, 401, "text/plain; charset=utf-8",
                            "请运行 docker compose exec fqdb fqdb gateway --url-only 获取管理链接。");
                    return;
                }
                var entry = leases.browser(leaseOwner,"entry",Map.of("id",session,"supplied",params.containsKey("session")));
                if ("redirect".equals(entry)) {
                    x.getResponseHeaders().set("Location", "/");
                    x.sendResponseHeaders(303, -1);
                    return;
                }
                x.getResponseHeaders().set("Set-Cookie", cookie + "=" + token + "; Path=/; HttpOnly; SameSite=Strict");
                GatewayContent.file(x, assets, "index.html", false);
            } else if (path.startsWith("/static/")) {
                GatewayContent.file(x, assets, path.substring(8), true);
            } else if (path.equals("/api/health")) {
                respond(x,new NativeBridge.Reply(200,Map.of("data_dir",dataDir.toString(),"status","running","container",container)));
            } else if (path.equals("/api/reports")) {
                var db = LocalFileEvidence.checked(dataDir,".state/state/index.sqlite3");
                var reports = runtime.getObject().call("storage.reports",Map.of("path",db.toString()));
                respond(x,new NativeBridge.Reply(200,reports));
            } else if (path.equals("/api/logs")) {
                var logs = runtime.getObject().call("worker.logs",Map.of("root",dataDir.toString(),"foreground",true));
                respond(x,new NativeBridge.Reply(200,logs));
            } else if (path.equals("/api/status")) {
                respond(x,bridge.invoke("status",Map.of()));
            } else if (path.equals("/api/console/coverage")) {
                try {
                    respond(x, new NativeBridge.Reply(200, calendars.read(dataDir, params)));
                } catch (NoSuchFileException error) {
                    respond(x, new NativeBridge.Reply(404, Map.of("error", "数据集目录中没有该范围。")));
                } catch (IOException error) {
                    respond(x, new NativeBridge.Reply(503, Map.of("error", "目录暂时无法读取，请稍后重试。")));
                }
            } else if (path.startsWith("/api/console/")) {
                String name = path.substring(13);
                boolean nativeView = Set.of("tasks","dataset","instruments").contains(name);
                var reply = bridge.invoke(nativeView ? "transfer_context" : "view", nativeView ? Map.of() :
                        Map.of("name",name,"params",params,"local",gate.get("local"),"seed",gate.get("seed")));
                if (nativeView && reply.status() == 200) {
                    var context = json.convertValue(reply.value(),OBJECT);
                    reply = new NativeBridge.Reply(200,transferView(name,params,context));
                }
                respond(x,reply);
            } else if (path.startsWith("/api/gateway/")) {
                events(x, path.substring(13));
            } else {
                respond(x, new NativeBridge.Reply(404, Map.of("detail", "Not Found")));
            }
            return;
        }
        if (method.equals("POST")) {
            Map<String, Object> body;
            try {
                body = json.readValue(x.getRequestBody(), OBJECT);
                if (body == null) throw new IllegalArgumentException();
            } catch (IOException | IllegalArgumentException e) {
                respond(x, new NativeBridge.Reply(422, Map.of("detail", "Expected a JSON object")));
                return;
            }
            if (path.startsWith("/api/action/")) {
                String name = path.substring(12);
                Object target = access.handle("gateway.action", Map.of("name", name, "body", body,
                        "overview", true, "container", container));
                boolean release = "background_release".equals(target);
                boolean exclusive = release && admission.reserve(1);
                NativeBridge.Reply result;
                boolean stopping = false;
                try {
                    result = bridge.invoke("action", Map.of("name", name, "body", body,
                            "bridge", target, "exclusive", exclusive));
                    stopping = result.status()==200 && ("shutdown".equals(target) ||
                            exclusive && result.value() instanceof Map<?,?> value && "stopping".equals(value.get("status")));
                } finally {
                    if (exclusive || stopping) admission.finish(stopping);
                }
                if (result.status() == 200 && "overview_refresh".equals(target)) calendars.invalidate();
                respond(x, result);
                return;
            }
            if (path.equals("/api/console/plan")) {
                var result = runtime.getObject().await("workbench.plan",Map.of("root",dataDir.toString(),
                        "primary",primary,"readonly",true,"authorized",List.of(),"body",body));
                respond(x,new NativeBridge.Reply(200,result.get("value")));
                return;
            }
            if (path.equals("/api/query")) {
                // Only an embedded client can supply mutable third-party symbol definitions.
                Object patterns = patternOverrides;
                if (patterns == null) {
                    var extension = bridge.invoke("symbol_overrides", Map.of());
                    if (extension.status()!=200) { respond(x,extension); return; }
                    patterns = extension.value();
                }
                body.put("patternOverrides",patterns);
                if (!body.containsKey("limit")) body.put("limit",100);
                if (!body.containsKey("offset")) body.put("offset",0);
                if (!body.containsKey("export")) body.put("export",false);
                var result = runtime.getObject().await("workbench.query",Map.of("root",dataDir.toString(),
                        "primary",primary,"readonly",true,"authorized",List.of(),"query",body));
                if (Boolean.TRUE.equals(body.get("export"))) {
                    x.getResponseHeaders().set("Content-Disposition", "attachment; filename=\"data.csv\"");
                    GatewayContent.text(x,200,"text/csv; charset=utf-8",(String)result.get("value"));
                } else respond(x,new NativeBridge.Reply(200,result.get("value")));
                return;
            }
        }
        respond(x, new NativeBridge.Reply(404, Map.of("detail", "Not Found")));
    }

    private void events(HttpExchange x, String session) throws IOException {
        String owner = leaseOwner;
        var attached = leases.browser(owner,"attach",Map.of("id",session));
        if (attached == null) {
            respond(x, new NativeBridge.Reply(410, Map.of("error", "Gateway session has ended")));
            return;
        }
        try {
            x.getResponseHeaders().set("Content-Type", "text/event-stream; charset=utf-8");
            x.sendResponseHeaders(200, 0);
            var out = x.getResponseBody();
            while (!Thread.currentThread().isInterrupted()) {
                var state = leases.browser(owner,"heartbeat",Map.of("id",session,"browser",true));
                out.write(("data: " + json.writeValueAsString(state) + "\n\n").getBytes(StandardCharsets.UTF_8));
                out.flush();
                if (!(state instanceof Map<?, ?> lease) || !Boolean.TRUE.equals(lease.get("active"))) break;
                try { Thread.sleep(2000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            }
        } finally {
            leases.browser(owner,"detach",Map.of("id",session,"connection",attached));
        }
    }

    private void respond(HttpExchange x, NativeBridge.Reply result) throws IOException {
        GatewayContent.bytes(x, result.status(), "application/json", json.writeValueAsBytes(result.value()), true);
    }

    private void respondQuietly(HttpExchange x, NativeBridge.Reply result) {
        try { respond(x, result); } catch (IOException ignored) { }
    }

    private Object transferView(String name, Map<String,Object> params, Map<String,Object> context) throws IOException {
        Path root = guard.checked();
        if (name.equals("tasks")) {
            context.put("path",LocalFileEvidence.checked(root,".state/state/index.sqlite3").toString());
            context.put("filters",params);
            return runtime.getObject().call("workbench.tasks",context);
        }
        if (!params.keySet().equals(Set.of("dataset","frequency")))
            throw new IllegalArgumentException("Expected dataset and frequency");
        context.put("root",root.toString());
        context.put("primary",primary);
        context.put("readonly",true);
        context.put("scope",params.get("dataset") + "/" + params.get("frequency"));
        return runtime.getObject().await("workbench." + name,context).get("value");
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
}
