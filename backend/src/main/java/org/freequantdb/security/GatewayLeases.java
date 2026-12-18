package org.freequantdb.security;

import org.freequantdb.interfaces.sdk.ManagementDomain;

import java.security.SecureRandom;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

/** Serialized lease changes for HTTP, terminal and resident gateways. Tokens stay in the JVM. */
@Service
public class GatewayLeases implements ManagementDomain {
    public static class Lease {
        public double deadline;
        public boolean browser;
        public boolean claimed;
        public Set<String> connections = new HashSet<>();
    }

    public static class State {
        public boolean resident;
        public boolean background;
        public Map<String, Lease> sessions = new HashMap<>();
    }

    private final Map<String,State> owners = new HashMap<>();
    private final ObjectMapper mapper;
    private final SecureRandom random = new SecureRandom();

    public GatewayLeases(ObjectMapper mapper) { this.mapper = mapper; }

    @Override public Set<String> operations() { return Set.of("gateway.lease"); }

    public synchronized void bind(String owner, boolean resident, boolean background) {
        var state = new State();
        state.resident = resident;
        state.background = background;
        owners.put(owner,state);
    }

    public synchronized void release(String owner) { owners.remove(owner); }

    public Object browser(String owner, String action, Map<String,Object> values) {
        var args = new HashMap<>(values);
        args.put("owner",owner);
        args.put("action",action);
        return handle("gateway.lease",args).get("result");
    }

    @Override public synchronized Map<String,Object> handle(String operation, Map<String, Object> args) {
        String owner = (String)args.get("owner");
        if (owner == null || owner.isEmpty()) throw new IllegalArgumentException("Missing lease owner");
        State previous = owners.get(owner);
        // Only activation has a prepare/commit handshake. A heartbeat mutates one session under this lock.
        boolean prepare = ("open".equals(args.get("action")) || "background".equals(args.get("action")))
                && !Boolean.TRUE.equals(args.get("activated"));
        State state = previous == null ? new State() : prepare ? mapper.convertValue(previous, State.class) : previous;
        if (previous == null) state.resident = Boolean.TRUE.equals(args.get("resident"));
        double now = args.get("now") instanceof Number value ? value.doubleValue() : System.nanoTime()/1e9;
        double ttl = 30.0;
        state.sessions.values().removeIf(s -> s.deadline <= now);
        String id = (String) args.get("id");
        Lease lease = state.sessions.get(id);
        String op = (String) args.get("action");
        Object result;
        boolean activate = false;
        switch (op) {
            case "available" -> result = available(state);
            case "has" -> result = lease != null;
            case "entry" -> result = state.background && Boolean.TRUE.equals(args.get("supplied")) && lease == null ? "redirect" : "open";
            case "background", "open" -> {
                if (!(args.get("persistent") instanceof Boolean)) {
                    throw new IllegalArgumentException("Persistent Gateway activation must be boolean");
                }
                if ("background".equals(op)) {
                    boolean enabled = Boolean.TRUE.equals(args.get("enabled"));
                    activate = enabled && !state.background;
                    state.background = enabled;
                    result = Map.of("background", enabled, "gateway", available(state));
                } else {
                    activate = true;
                    id = token(24);
                    lease = new Lease();
                    lease.deadline = now + ttl;
                    state.sessions.put(id, lease);
                    result = Map.of("session_id", id, "active", true, "browser_seen", false,
                                    "background", state.background);
                }
            }
            case "heartbeat" -> {
                var status = new LinkedHashMap<String, Object>();
                status.put("session_id", id);
                status.put("active", lease != null);
                if (lease != null) {
                    boolean browser = Boolean.TRUE.equals(args.get("browser"));
                    if (browser || !lease.browser) lease.deadline = now + ttl;
                    lease.browser |= browser;
                    status.put("browser_seen", lease.browser);
                }
                result = status;
            }
            case "claim" -> {
                boolean allowed = lease != null && !lease.browser && !lease.claimed;
                if (allowed) lease.claimed = true;
                result = allowed;
            }
            case "attach" -> {
                String link = lease == null ? null : token(12);
                if (lease != null) {
                    lease.connections.add(link);
                    lease.browser = true;
                    lease.deadline = now + ttl;
                }
                result = link;
            }
            case "detach" -> {
                if (lease != null) {
                    lease.connections.remove(args.get("connection"));
                    if (lease.connections.isEmpty()) lease.deadline = now + 3;
                }
                result = null;
            }
            case "close" -> {
                if (!(args.get("grace") instanceof Number number) || !(number.doubleValue() >= 0 && number.doubleValue() <= 3)) {
                    throw new IllegalArgumentException("Gateway close grace must be between 0 and 3 seconds");
                }
                if (lease != null) {
                    lease.deadline = now + number.doubleValue();
                    if (lease.deadline <= now) state.sessions.remove(id);
                }
                result = Map.of("status", "closed", "gateway", available(state));
            }
            case "stop" -> {
                state.resident = false;
                state.background = false;
                state.sessions.clear();
                result = null;
            }
            default -> throw new IllegalArgumentException("Unknown gateway lease operation");
        }
        var reply = new LinkedHashMap<String, Object>();
        // Confirm native activation before issuing a token. Concurrent heartbeats stay valid.
        if (activate && !Boolean.TRUE.equals(args.get("activated"))) return Map.of("activate",true);
        if (!available(state) || "stop".equals(op)) owners.remove(owner);
        else owners.put(owner,state);
        reply.put("background",state.background);
        reply.put("result", result);
        reply.put("activate", activate);
        reply.put("interactive", !state.sessions.isEmpty());
        reply.put("gateway", available(state));
        return reply;
    }

    private boolean available(State state) {
        return state.resident || state.background || !state.sessions.isEmpty();
    }

    public String token(int length) {
        byte[] bytes = new byte[length];
        random.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }
}
