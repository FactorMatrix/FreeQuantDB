package org.freequantdb.infrastructure.torrent;

import com.frostwire.jlibtorrent.Address;
import com.frostwire.jlibtorrent.Entry;
import com.frostwire.jlibtorrent.SessionHandle;
import com.frostwire.jlibtorrent.Sha1Hash;
import com.frostwire.jlibtorrent.TcpEndpoint;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/** Downloader-side scope supply lookup, candidate caching, and NAT demand publishing. */
final class RendezvousLookup {
    static final int FANOUT_LIMIT = 4;
    static final int MAX_DEMAND_HASHES = 8;
    private static final int MAX_CANDIDATES_PER_SCOPE = 64;
    private static final double SUPPLY_LOOKUP_INTERVAL = 15.0;
    private static final double EMPTY_LOOKUP_RETRY = 4.0;
    private static final double CANDIDATE_TTL = 1_800.0;
    private static final double BACKOFF_SECONDS = 30.0;
    private static final double DEMAND_DELAY_SECONDS = 2.0;
    private static final double DEMAND_REPUBLISH_INTERVAL = 90.0;

    private static final class Candidate {
        final String host;
        final int port;
        int score;
        double lastSeenAt;
        double backoffUntil;

        Candidate(String host, int port, double now) {
            this.host = host;
            this.port = port;
            this.score = 2;
            this.lastSeenAt = now;
        }
    }

    private static final class ScopeState {
        final String scope;
        final Sha1Hash supplyKey;
        final Sha1Hash demandKey;
        final int demandSlot;
        final Map<String, Candidate> candidates = new LinkedHashMap<>();
        double nextSupplyLookupAt;
        int cursor;
        List<String> publishedDemand = List.of();
        double lastDemandPublishedAt;

        ScopeState(String scope, int demandSlot) {
            this.scope = scope;
            this.supplyKey = RendezvousKey.supplyKey(scope);
            this.demandKey = RendezvousKey.demandKey(scope);
            this.demandSlot = demandSlot;
        }
    }

    private final Map<String, ScopeState> scopes = new LinkedHashMap<>();
    private final Map<Sha1Hash, String> supplyHashToScope = new HashMap<>();
    private final Map<String, Double> firstSeenNeedingPeers = new HashMap<>();

    void registerScope(String rawScope) {
        if (rawScope == null || rawScope.isBlank()) return;
        String scope = RendezvousKey.normalizeScope(rawScope);
        scopes.computeIfAbsent(scope, key -> {
            var state = new ScopeState(key, ThreadLocalRandom.current().nextInt(RendezvousKey.DEMAND_SLOTS));
            supplyHashToScope.put(state.supplyKey, key);
            return state;
        });
    }

    boolean recordSupplyReply(Sha1Hash infoHash, List<TcpEndpoint> peers, double now,
                              int selfPort, String selfExternalIp) {
        String scope = supplyHashToScope.get(infoHash);
        if (scope == null || peers == null || peers.isEmpty()) return false;
        var state = scopes.get(scope);
        if (state == null) return false;
        for (TcpEndpoint endpoint : peers) {
            String host = endpoint.address().toString();
            int port = endpoint.port();
            if (port <= 0 || isSelfEndpoint(host, port, selfPort, selfExternalIp)) continue;
            String key = host + ":" + port;
            var candidate = state.candidates.get(key);
            if (candidate == null) {
                if (state.candidates.size() >= MAX_CANDIDATES_PER_SCOPE) evictLowest(state.candidates);
                state.candidates.put(key, new Candidate(host, port, now));
            } else {
                candidate.lastSeenAt = now;
                candidate.score = Math.min(10, Math.max(candidate.score + 1, 2));
                candidate.backoffUntil = Math.min(candidate.backoffUntil, now);
            }
        }
        return true;
    }

    boolean handleActiveDownload(String identity, String rawScope, int numPeers, double now,
                                 DhtBudget budget, SessionHandle session, boolean discovery,
                                 int selfPort, String selfExternalIp, List<TcpEndpoint> targetsOut) {
        if (rawScope == null || rawScope.isBlank()) return false;
        registerScope(rawScope);
        String scope = RendezvousKey.normalizeScope(rawScope);
        var state = scopes.get(scope);
        pruneExpired(state.candidates, now);

        if (!discovery) {
            firstSeenNeedingPeers.remove(identity);
            return false;
        }
        if (numPeers == 0) firstSeenNeedingPeers.putIfAbsent(identity, now);
        else firstSeenNeedingPeers.remove(identity);

        if (numPeers < FANOUT_LIMIT && now >= state.nextSupplyLookupAt && budget.tryAcquire(now)) {
            boolean hasUsable = !healthyCandidates(state, now, selfPort, selfExternalIp).isEmpty();
            state.nextSupplyLookupAt = now + (hasUsable ? SUPPLY_LOOKUP_INTERVAL : EMPTY_LOOKUP_RETRY);
            session.dhtGetPeers(state.supplyKey);
        }

        if (numPeers == 0) {
            targetsOut.addAll(selectCandidates(state, FANOUT_LIMIT, now, selfPort, selfExternalIp));
        }
        Double waitedSince = firstSeenNeedingPeers.get(identity);
        return waitedSince != null && (now - waitedSince >= DEMAND_DELAY_SECONDS);
    }

    void syncDemand(Map<String, List<String>> needyByScope, double now, boolean discovery,
                    int listenPort, String externalIp, DhtBudget budget, SessionHandle session) {
        if (!discovery || listenPort <= 0) return;
        for (var entry : needyByScope.entrySet()) {
            registerScope(entry.getKey());
        }
        var clearScopes = new HashSet<String>();
        for (var state : scopes.values()) {
            List<String> wanted = needyByScope.getOrDefault(state.scope, List.of());
            List<String> bounded = wanted.size() <= MAX_DEMAND_HASHES
                    ? List.copyOf(wanted) : List.copyOf(wanted.subList(0, MAX_DEMAND_HASHES));
            boolean changed = !bounded.equals(state.publishedDemand);
            boolean republishDue = !bounded.isEmpty() && now >= state.lastDemandPublishedAt + DEMAND_REPUBLISH_INTERVAL;
            if (!changed && !republishDue) continue;
            if (bounded.isEmpty() && state.publishedDemand.isEmpty()) continue;

            if (!bounded.isEmpty() && budget.tryAcquire(now)) {
                session.dhtAnnounce(state.demandKey, listenPort, (byte) 0);
            }
            if (budget.tryAcquire(now)) {
                var slot = RendezvousKey.demandSlot(state.scope, state.demandSlot);
                session.dhtPutItem(slot.publicKey(), slot.secretKey(), demandEntry(listenPort, externalIp, bounded), slot.salt());
                state.publishedDemand = bounded;
                state.lastDemandPublishedAt = now;
                if (bounded.isEmpty()) clearScopes.add(state.scope);
            }
        }
        clearScopes.forEach(s -> firstSeenNeedingPeers.entrySet().removeIf(e -> e.getValue() < now - CANDIDATE_TTL));
    }

    void forgetDownload(String identity) {
        firstSeenNeedingPeers.remove(identity);
    }

    void markFailure(String rawScope, TcpEndpoint endpoint, double now) {
        if (rawScope == null || endpoint == null) return;
        var state = scopes.get(RendezvousKey.normalizeScope(rawScope));
        if (state == null) return;
        var candidate = state.candidates.get(endpoint.address().toString() + ":" + endpoint.port());
        if (candidate != null) {
            candidate.score = Math.max(0, candidate.score - 1);
            candidate.backoffUntil = now + BACKOFF_SECONDS;
        }
    }

    int cachedCandidateCount() {
        return scopes.values().stream().mapToInt(s -> s.candidates.size()).sum();
    }

    void triggerSupplyLookup(String rawScope, SessionHandle session, double now) {
        registerScope(rawScope);
        var state = scopes.get(RendezvousKey.normalizeScope(rawScope));
        if (state == null) return;
        pruneExpired(state.candidates, now);
        state.nextSupplyLookupAt = now + EMPTY_LOOKUP_RETRY;
        session.dhtGetPeers(state.supplyKey);
    }

    List<String> registeredScopes() {
        return List.copyOf(scopes.keySet());
    }

    List<Map<String, Object>> snapshotCandidates(List<String> filterScopes, double now,
                                                 int selfPort, String selfExternalIp) {
        var rows = new ArrayList<Map<String, Object>>();
        var targets = filterScopes == null || filterScopes.isEmpty() ? List.copyOf(scopes.keySet()) : filterScopes;
        for (String raw : targets) {
            if (raw == null || raw.isBlank()) continue;
            var state = scopes.get(RendezvousKey.normalizeScope(raw));
            if (state == null) continue;
            pruneExpired(state.candidates, now);
            for (var c : state.candidates.values()) {
                if (isSelfEndpoint(c.host, c.port, selfPort, selfExternalIp)) continue;
                String ip = c.host.startsWith("::ffff:") && c.host.lastIndexOf('.') >= 0
                        ? c.host.substring(7) : c.host;
                var item = new LinkedHashMap<String, Object>();
                item.put("ip", ip);
                item.put("port", c.port);
                item.put("endpoint", (ip.contains(":") ? "[" + ip + "]" : ip) + ":" + c.port);
                item.put("scope", state.scope);
                item.put("score", c.score);
                item.put("age_seconds", Math.max(0L, Math.round(now - c.lastSeenAt)));
                rows.add(item);
            }
        }
        rows.sort(Comparator.<Map<String, Object>>comparingLong(r -> ((Number) r.get("age_seconds")).longValue())
                .thenComparing(r -> String.valueOf(r.get("scope")))
                .thenComparing(r -> String.valueOf(r.get("endpoint"))));
        return rows;
    }

    private static Entry demandEntry(int listenPort, String externalIp, List<String> hashes) {
        var payload = new LinkedHashMap<String, Entry>();
        payload.put("p", new Entry(listenPort));
        if (externalIp != null && !externalIp.isBlank()) payload.put("a", new Entry(externalIp));
        var encoded = new ArrayList<Entry>(hashes.size());
        for (String hash : hashes) encoded.add(new Entry(hash));
        payload.put("w", Entry.fromList(encoded));
        return Entry.fromMap(payload);
    }

    private static List<TcpEndpoint> selectCandidates(ScopeState state, int limit, double now,
                                                    int selfPort, String selfExternalIp) {
        var healthy = healthyCandidates(state, now, selfPort, selfExternalIp);
        if (healthy.isEmpty()) return List.of();
        healthy.sort(Comparator.comparingInt((Candidate c) -> c.score).reversed());
        int count = Math.min(limit, healthy.size());
        int start = Math.floorMod(state.cursor, healthy.size());
        state.cursor = (start + count) % healthy.size();
        var picked = new ArrayList<TcpEndpoint>(count);
        for (int i = 0; i < count; i++) {
            var c = healthy.get((start + i) % healthy.size());
            picked.add(new TcpEndpoint(c.host, c.port));
        }
        return picked;
    }

    private static List<Candidate> healthyCandidates(ScopeState state, double now, int selfPort, String selfExternalIp) {
        var healthy = new ArrayList<Candidate>();
        for (var c : state.candidates.values()) {
            if (now < c.backoffUntil || isSelfEndpoint(c.host, c.port, selfPort, selfExternalIp)) continue;
            healthy.add(c);
        }
        return healthy;
    }

    private static void pruneExpired(Map<String, Candidate> candidates, double now) {
        candidates.values().removeIf(c -> (now - c.lastSeenAt) > CANDIDATE_TTL);
    }

    private static void evictLowest(Map<String, Candidate> candidates) {
        String worstKey = null;
        int worstScore = Integer.MAX_VALUE;
        for (var row : candidates.entrySet()) {
            if (row.getValue().score < worstScore) {
                worstScore = row.getValue().score;
                worstKey = row.getKey();
            }
        }
        if (worstKey != null) candidates.remove(worstKey);
    }

    static boolean isSelfEndpoint(String host, int port, int selfPort, String selfExternalIp) {
        if (port <= 0 || selfPort <= 0 || port != selfPort) return false;
        if (host.equals(selfExternalIp) || host.equals("0.0.0.0") || host.equals("::")) return true;
        if (!Address.isValid(host)) return false;
        return new Address(host).isLoopback();
    }
}
