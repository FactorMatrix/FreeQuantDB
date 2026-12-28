package org.freequantdb.security;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** Browser tickets belong to a running listener. Tabs do not own the resident service. */
@Service
public final class GatewayLeases {
    public record Ticket(@JsonProperty("session_id") String id, boolean active,
                         @JsonProperty("browser_seen") boolean browserSeen, boolean background) {}
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record Heartbeat(@JsonProperty("session_id") String id, boolean active,
                            @JsonProperty("browser_seen") Boolean browserSeen) {}
    public record Closed(String status, boolean gateway) {}

    private static final long TTL = TimeUnit.SECONDS.toNanos(30);
    private static final long GRACE = TimeUnit.SECONDS.toNanos(3);

    private static final class Lease {
        long deadline;
        long redeemUntil;
        boolean browser;
        boolean claimed;
        final Set<String> connections = new HashSet<>();
    }

    private final Map<String, Map<String, Lease>> listeners = new HashMap<>();
    private final Map<String, LinkedHashMap<String, Long>> browsers = new HashMap<>();
    private static final long SESSION_LIFETIME = TimeUnit.HOURS.toNanos(12);
    private final SecureRandom random = new SecureRandom();
    private final LongSupplier clock;

    public GatewayLeases() { this(System::nanoTime); }

    GatewayLeases(LongSupplier clock) { this.clock = clock; }

    public synchronized void bind(String owner) {
        if (listeners.putIfAbsent(owner, new HashMap<>()) != null)
            throw new IllegalStateException("Listener already registered");
        browsers.put(owner, new LinkedHashMap<>());
    }

    public synchronized void release(String owner) {
        listeners.remove(owner);
        browsers.remove(owner);
    }

    public synchronized String exchange(String owner, String ticket) {
        if (!claim(owner, ticket)) return null;
        var sessions = browsers.get(owner);
        long now = clock.getAsLong();
        sessions.values().removeIf(deadline -> now - deadline >= 0);
        if (sessions.size() >= 256) sessions.remove(sessions.keySet().iterator().next());
        String cookie = token(32);
        sessions.put(sha256Hex(cookie), now + SESSION_LIFETIME);
        return cookie;
    }

    public synchronized boolean authenticated(String owner, String cookie) {
        var sessions = browsers.get(owner);
        if (sessions == null || cookie == null || cookie.isBlank()) return false;
        String digest = sha256Hex(cookie);
        Long deadline = sessions.get(digest);
        if (deadline == null) return false;
        if (clock.getAsLong() - deadline < 0) return true;
        sessions.remove(digest);
        return false;
    }

    /** Exports SHA-256 cookie digests and their remaining lifetime in milliseconds for upgrade handoff. */
    public synchronized Map<String, Long> exportBrowsers(String owner) {
        var sessions = browsers.get(owner);
        if (sessions == null || sessions.isEmpty()) return Map.of();
        long now = clock.getAsLong();
        sessions.values().removeIf(deadline -> now - deadline >= 0);
        var out = new LinkedHashMap<String, Long>();
        for (var entry : sessions.entrySet()) {
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(entry.getValue() - now);
            if (remainingMs > 0) out.put(entry.getKey(), remainingMs);
        }
        return out;
    }

    /** Restores SHA-256 cookie digests across an in-place upgrade restart. */
    public synchronized void importBrowsers(String owner, Map<String, Long> remainingMillisByDigest) {
        var sessions = browsers.get(owner);
        if (sessions == null || remainingMillisByDigest == null || remainingMillisByDigest.isEmpty()) return;
        long now = clock.getAsLong();
        long maxMillis = TimeUnit.NANOSECONDS.toMillis(SESSION_LIFETIME);
        for (var entry : remainingMillisByDigest.entrySet()) {
            String digest = entry.getKey();
            Long remaining = entry.getValue();
            if (digest == null || !digest.matches("^[0-9a-f]{64}$") || remaining == null || remaining <= 0) continue;
            if (sessions.size() >= 256) sessions.remove(sessions.keySet().iterator().next());
            sessions.put(digest, now + TimeUnit.MILLISECONDS.toNanos(Math.min(remaining, maxMillis)));
        }
    }

    private static String sha256Hex(String value) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    public synchronized boolean available(String owner) { return listeners.containsKey(owner); }

    private Lease lookup(String owner, String id, long now) {
        var sessions = listeners.get(owner);
        if (sessions == null) return null;
        var lease = sessions.get(id);
        if (lease != null && now - lease.deadline >= 0) {
            sessions.remove(id);
            return null;
        }
        return lease;
    }

    public synchronized Ticket open(String owner) {
        return open(owner, true);
    }

    public synchronized Ticket open(String owner, boolean redeemable) {
        return open(owner, redeemable, 30L);
    }

    public synchronized Ticket open(String owner, boolean redeemable, long ttlSeconds) {
        var sessions = listeners.get(owner);
        if (sessions == null) throw new IllegalStateException("Gateway is not running");
        long clampedTtl = TimeUnit.SECONDS.toNanos(Math.max(30L, Math.min(3600L, ttlSeconds)));
        long now = clock.getAsLong();
        sessions.values().removeIf(lease -> now - lease.deadline >= 0);
        String id = token(24);
        var lease = new Lease();
        lease.deadline = now + clampedTtl;
        lease.redeemUntil = lease.deadline;
        lease.claimed = !redeemable;
        sessions.put(id, lease);
        return new Ticket(id, true, lease.browser, available(owner));
    }

    public synchronized boolean valid(String owner, String id) {
        return lookup(owner, id, clock.getAsLong()) != null;
    }

    public synchronized boolean claim(String owner, String id) {
        var lease = lookup(owner, id, clock.getAsLong());
        if (lease == null || lease.browser || lease.claimed || clock.getAsLong() - lease.redeemUntil >= 0) return false;
        lease.claimed = true;
        return true;
    }

    public synchronized Heartbeat heartbeat(String owner, String id, boolean browser) {
        long now = clock.getAsLong();
        var lease = lookup(owner, id, now);
        if (lease == null) return new Heartbeat(id, false, null);
        if (browser || !lease.browser) lease.deadline = now + TTL;
        lease.browser |= browser;
        return new Heartbeat(id, true, lease.browser);
    }

    public synchronized String attach(String owner, String id) {
        long now = clock.getAsLong();
        var lease = lookup(owner, id, now);
        if (lease == null) return null;
        String link = token(12);
        lease.connections.add(link);
        lease.browser = true;
        lease.deadline = now + TTL;
        return link;
    }

    public synchronized void detach(String owner, String id, String connection) {
        long now = clock.getAsLong();
        var lease = lookup(owner, id, now);
        if (lease != null && lease.connections.remove(connection) && lease.connections.isEmpty())
            lease.deadline = now + GRACE;
    }

    public synchronized Closed close(String owner, String id, Number grace) {
        if (grace == null || !(grace.doubleValue() >= 0 && grace.doubleValue() <= 3))
            throw new IllegalArgumentException("Gateway close grace must be between 0 and 3 seconds");
        long now = clock.getAsLong();
        var lease = lookup(owner, id, now);
        if (lease != null && lease.connections.size() <= 1)
            lease.deadline = now + (long) (grace.doubleValue() * 1_000_000_000L);
        return new Closed("closed", available(owner));
    }

    public String token(int length) {
        byte[] bytes = new byte[length];
        random.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }
}
