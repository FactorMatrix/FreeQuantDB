package org.freequantdb.interfaces.mcp;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.interfaces.sdk.ManagementDomain;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.*;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;

@Service
public final class McpServer implements ManagementDomain {
    private final ObjectMapper json;
    private final ObjectProvider<McpTools> tools;
    private final AsyncOperations jobs;
    private final ExecutorService requests = Executors.newFixedThreadPool(2);
    private final JsonNode definitions;
    private static final String SKILL = "fqdb://skill";

    public McpServer(ObjectMapper json, ObjectProvider<McpTools> tools, AsyncOperations jobs) throws IOException {
        this.json = json;
        this.tools = tools;
        this.jobs = jobs;
        definitions = json.readTree(resource("mcp-tools.json"));
    }

    private static String resource(String name) throws IOException {
        try (var stream = McpServer.class.getResourceAsStream("/org/freequantdb/core/" + name)) {
            if (stream == null) throw new IOException("Missing packaged " + name);
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    @PreDestroy void close() { requests.shutdownNow(); }
    public Set<String> operations() { return Set.of("mcp.request"); }

    @SuppressWarnings("unchecked")
    public Object handle(String operation, Map<String,Object> args) {
        return jobs.submit(requests, () -> {
            try {
                return Collections.singletonMap("response", process((String)args.get("line"), (String)args.get("root"), (Map<String,Object>)args.get("selection")));
            } catch (McpTools.OwnerRequired owner) {
                if (Boolean.TRUE.equals(args.get("attempted"))) {
                    try {
                        var id = json.readTree((String)args.get("line")).get("id");
                        return Map.of("response", toolError(id, (String)args.getOrDefault("start_error","Transfer service unavailable")));
                    } catch (IOException invalid) { throw new IllegalArgumentException(invalid); }
                }
                return Map.of("start", owner.getMessage());
            }
        });
    }

    public void serve(String[] argv, BufferedReader input, PrintStream output) throws IOException {
        String root = null;
        if (argv.length == 3 && Set.of("-d", "--data-dir").contains(argv[1])) root = argv[2];
        else if (argv.length != 1) throw new IllegalArgumentException("Usage: mcp [-d DIRECTORY]");
        for (String line; (line = input.readLine()) != null;) {
            Object response;
            try { response = process(line, root, null); }
            catch (McpTools.OwnerRequired owner) {
                response = toolError(json.readTree(line).get("id"), "Start the local transfer service before downloading");
            }
            if (response != null) {
                output.write(json.writeValueAsBytes(response));
                output.write('\n');
                output.flush();
            }
        }
    }

    private Object process(String line, String root, Map<String,Object> selection) {
        if (line == null || line.isBlank()) return null;
        JsonNode request;
        try { request = json.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(line); }
        catch (JsonProcessingException e) { return error(null, -32700, "Parse error"); }
        if (!request.isObject()) return error(null, -32600, "Invalid Request: expected JSON object");
        var id = request.get("id");
        if (id == null || id.isNull()) return null;
        if (!request.path("method").isTextual()) return error(id, -32600, "Invalid Request: missing string method");
        String method = request.get("method").asText();
        var params = request.path("params");
        if (!params.isMissingNode() && !params.isObject()) return error(id, -32602, "Invalid params: expected object");
        if (method.startsWith("notifications/")) return null;
        try {
            return switch (method) {
                case "initialize" -> result(id, Map.of("protocolVersion","2024-11-05",
                        "capabilities",Map.of("tools", Map.of(), "resources", Map.of()),
                        "serverInfo",Map.of("name","fqdb","version", Objects.toString(
                                getClass().getPackage().getImplementationVersion(), "dev"))));
                case "ping" -> result(id, Map.of());
                case "tools/list" -> result(id, Map.of("tools",definitions));
                case "resources/list" -> result(id, Map.of("resources",List.of(Map.of("uri",SKILL,
                        "name","fqdb-skill","description","FreeQuantDB Agent Skill usage and dataset reference",
                        "mimeType","text/markdown"))));
                case "resources/read" -> SKILL.equals(params.path("uri").asText())
                        ? result(id, Map.of("contents",List.of(Map.of("uri",SKILL,"mimeType","text/markdown",
                                "text",resource("SKILL.md"))))) : error(id,-32602,"Unknown resource URI");
                case "tools/call" -> execute(id, params, root, selection);
                default -> error(id,-32601,"Method not found: " + method);
            };
        } catch (McpTools.OwnerRequired needed) { throw needed; }
        catch (Exception error) {
            Throwable cause = error instanceof CompletionException ? error.getCause() : error;
            return toolError(id, Objects.toString(cause.getMessage(), "Tool failed"));
        }
    }

    private Object execute(JsonNode id, JsonNode params, String root, Map<String,Object> selection) throws IOException, InterruptedException {
        String name = params.path("name").textValue();
        var input = params.path("arguments");
        if (name == null || !input.isMissingNode() && !input.isObject())
            return error(id, -32602, "Invalid tools/call parameters");
        for (var tool : definitions) {
            if (!name.equals(tool.path("name").asText())) continue;
            for (var key : tool.path("inputSchema").path("required"))
                if (!input.hasNonNull(key.asText())) return error(id, -32602,"Missing " + key.asText());
            Map<String,Object> args = input.isMissingNode() ? Map.of()
                    : json.convertValue(input, new com.fasterxml.jackson.core.type.TypeReference<>() {});
            Object value = tools.getObject().execute(name, args, root, selection);
            return result(id, Map.of("structuredContent", value, "isError",false,
                    "content", List.of(Map.of("type","text","text",json.writeValueAsString(value)))));
        }
        return error(id, -32602, "Unknown tool: " + name);
    }

    private static Object result(JsonNode id, Object value) {
        return Map.of("jsonrpc","2.0","id",id,"result",value);
    }

    private static Object toolError(JsonNode id, String message) {
        return result(id, Map.of("content",List.of(Map.of("type","text","text",message)), "isError", true));
    }

    private static Object error(JsonNode id, int code, String message) {
        return Map.of("jsonrpc","2.0","id",id == null ? com.fasterxml.jackson.databind.node.NullNode.instance : id,
                "error",Map.of("code",code,"message",message));
    }
}
