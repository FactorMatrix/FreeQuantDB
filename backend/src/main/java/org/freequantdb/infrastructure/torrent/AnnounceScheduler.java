package org.freequantdb.infrastructure.torrent;

import com.frostwire.jlibtorrent.Address;
import com.frostwire.jlibtorrent.Entry;
import com.frostwire.jlibtorrent.SessionHandle;
import com.frostwire.jlibtorrent.Sha1Hash;
import com.frostwire.jlibtorrent.TcpEndpoint;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Consumer;
import java.util.function.Predicate;

/** Budget-paced seeder scheduler: scope supply announces, NAT demand polling, and legacy rotation. */
final class AnnounceScheduler {
    static final double SUPPLY_ANNOUNCE_INTERVAL = 1_500.0;
    static final double SUPPLY_JITTER = 60.0;
    static final double MIN_DEMAND_POLL_INTERVAL = 8.0;
    static final double MAX_DEMAND_POLL_INTERVAL = 90.0;
    static final double DEMAND_PEER_TTL = 180.0;
    static final double MUTABLE_WINDOW_SECONDS = 5.0;
    static final double WAKE_IDLE_GRACE = 30.0;
    static final double LEGACY_ROTATION_INTERVAL = 20.0;

    record WakeCommand(String identity, List<TcpEndpoint> endpoints) {}

    private record PeerRecord(String host, int port, double seenAt) {}

    private static final class ScopeSchedule {
        final String scope;
        final Sha1Hash supplyKey;
        final Sha1Hash demandKey;
        final Map<String, PeerRecord> demandPeers = new LinkedHashMap<>();
        double nextSupplyAnnounceAt;
        boolean confirmedWithDht;
        double nextDemandPollAt;
        boolean pendingSlotPoll;
        int nextSlotIndex;

        ScopeSchedule(String scope, double now) {
            this.scope = scope;
            this.supplyKey = RendezvousKey.supplyKey(scope);
            this.demandKey = RendezvousKey.demandKey(scope);
            double stagger = ThreadLocalRandom.current().nextDouble(0.0, 1.5);
            this.nextSupplyAnnounceAt = now + stagger;
            this.nextDemandPollAt = now + 1.0 + stagger;
        }
    }

    private final Map<String, ScopeSchedule> schedules = new LinkedHashMap<>();
    private final Map<Sha1Hash, String> demandHashToScope = new HashMap<>();
    private final Map<String, Double> wokenSeedsUntil = new LinkedHashMap<>();
    private double mutableWindowUntil;
    private double nextLegacyRotationAt;
    private int legacyCursor;
    private boolean sawDhtNodes;

    void syncScopes(Set<String> activeSeedScopes, double now) {
        schedules.entrySet().removeIf(entry -> {
            if (activeSeedScopes.contains(entry.getKey())) return false;
            demandHashToScope.remove(entry.getValue().demandKey);
            return true;
        });
        for (String scope : activeSeedScopes) {
            schedules.computeIfAbsent(scope, s -> {
                var state = new ScopeSchedule(s, now);
                demandHashToScope.put(state.demandKey, s);
                return state;
            });
        }
    }

    void resetDueTimers(double now) {
        int i = 0;
        for (var state : schedules.values()) {
            double stagger = (i++ % 8) * 0.25;
            state.nextSupplyAnnounceAt = Math.min(state.nextSupplyAnnounceAt, now + stagger);
            state.confirmedWithDht = false;
            state.nextDemandPollAt = Math.min(state.nextDemandPollAt, now + stagger);
        }
    }

    boolean tick(double now, boolean discovery, Reachability reachability, long dhtNodes, int listenPort,
                 boolean legacyRotation, List<String> silentSeedIds, Set<String> hotSeeds,
                 DhtBudget budget, SessionHandle session, Consumer<String> dhtAnnounceTorrentFn) {
        if (!discovery || listenPort <= 0) return false;
        if (dhtNodes > 0 && !sawDhtNodes) {
            sawDhtNodes = true;
            resetDueTimers(now);
        } else if (dhtNodes == 0) {
            sawDhtNodes = false;
        }

        if (reachability.allowsSupplyAnnounce()) {
            tickSupply(now, dhtNodes, listenPort, budget, session);
        }
        if (reachability.shouldPollDemand()) {
            tickDemand(now, budget, session);
        }
        if (legacyRotation && !silentSeedIds.isEmpty() && now >= nextLegacyRotationAt
                && budget.availableTokens(now) >= 3.0) {
            rotateLegacySeed(now, silentSeedIds, hotSeeds, budget, dhtAnnounceTorrentFn);
        }
        return now < mutableWindowUntil;
    }

    boolean onDemandPeersReply(Sha1Hash infoHash, List<TcpEndpoint> peers, double now,
                                 int selfPort, String selfExternalIp) {
        String scope = demandHashToScope.get(infoHash);
        if (scope == null || peers == null || peers.isEmpty()) return false;
        var state = schedules.get(scope);
        if (state == null) return false;
        boolean added = false;
        for (TcpEndpoint ep : peers) {
            String host = ep.address().toString();
            int port = ep.port();
            if (port <= 0 || RendezvousLookup.isSelfEndpoint(host, port, selfPort, selfExternalIp)) continue;
            state.demandPeers.put(host + ":" + port, new PeerRecord(host, port, now));
            added = true;
        }
        if (added) {
            state.pendingSlotPoll = true;
            state.nextSlotIndex = 0;
            mutableWindowUntil = Math.max(mutableWindowUntil, now + MUTABLE_WINDOW_SECONDS);
        }
        return added;
    }

    List<WakeCommand> onMutableItem(byte[] publicKey, Entry item, double now, Predicate<String> hasLocalSeed) {
        var slot = RendezvousKey.slotForPublicKey(publicKey);
        if (slot == null) return List.of();
        var state = schedules.get(slot.scope());
        if (state == null) return List.of();
        state.demandPeers.values().removeIf(p -> (now - p.seenAt()) > DEMAND_PEER_TTL);

        Map<String, Entry> dict;
        try {
            dict = item.dictionary();
        } catch (RuntimeException ignored) {
            return List.of();
        }
        if (dict == null || !dict.containsKey("w")) return List.of();

        int claimedPort = -1;
        try {
            if (dict.containsKey("p")) claimedPort = (int) dict.get("p").integer();
        } catch (RuntimeException ignored) { }

        String claimedIp = null;
        try {
            if (dict.containsKey("a")) {
                String candidate = dict.get("a").string();
                if (Address.isValid(candidate)) {
                    var addr = new Address(candidate);
                    if (!addr.isUnspecified() && !addr.isMulticast() && !addr.isLoopback()) claimedIp = candidate;
                }
            }
        } catch (RuntimeException ignored) { }

        List<String> matchedIds = new ArrayList<>();
        try {
            for (Entry hashEntry : dict.get("w").list()) {
                String id = hashEntry.string();
                if (id != null && id.length() == 40 && hasLocalSeed.test(id)) matchedIds.add(id);
            }
        } catch (RuntimeException ignored) {
            return List.of();
        }
        if (matchedIds.isEmpty()) return List.of();

        var targets = resolveDemandTargets(state, claimedIp, claimedPort);
        if (targets.isEmpty()) return List.of();
        var commands = new ArrayList<WakeCommand>(matchedIds.size());
        for (String id : matchedIds) commands.add(new WakeCommand(id, targets));
        return commands;
    }

    void markWoken(String identity, double now) {
        wokenSeedsUntil.put(identity, now + WAKE_IDLE_GRACE);
    }

    void removeWoken(String identity) {
        wokenSeedsUntil.remove(identity);
    }

    Map<String, Double> wokenSeedsSnapshot() {
        return Map.copyOf(wokenSeedsUntil);
    }

    private void tickSupply(double now, long dhtNodes, int listenPort, DhtBudget budget, SessionHandle session) {
        for (var state : schedules.values()) {
            if (now < state.nextSupplyAnnounceAt) continue;
            if (!budget.tryAcquire(now)) break;
            session.dhtAnnounce(state.supplyKey, listenPort, (byte) 0);
            if (dhtNodes > 0) {
                state.confirmedWithDht = true;
                double jitter = ThreadLocalRandom.current().nextDouble(0.0, SUPPLY_JITTER);
                state.nextSupplyAnnounceAt = now + SUPPLY_ANNOUNCE_INTERVAL + jitter;
            } else {
                state.confirmedWithDht = false;
                state.nextSupplyAnnounceAt = now + 2.0;
            }
        }
    }

    private void tickDemand(double now, DhtBudget budget, SessionHandle session) {
        double demandInterval = Math.max(MIN_DEMAND_POLL_INTERVAL, Math.min(MAX_DEMAND_POLL_INTERVAL, schedules.size() * 6.0));
        for (var state : schedules.values()) {
            state.demandPeers.values().removeIf(p -> (now - p.seenAt()) > DEMAND_PEER_TTL);
            if (now >= state.nextDemandPollAt) {
                if (!budget.tryAcquire(now)) break;
                state.nextDemandPollAt = now + demandInterval;
                session.dhtGetPeers(state.demandKey);
            }
            if (state.pendingSlotPoll) {
                mutableWindowUntil = Math.max(mutableWindowUntil, now + MUTABLE_WINDOW_SECONDS);
                while (state.nextSlotIndex < RendezvousKey.DEMAND_SLOTS) {
                    if (!budget.tryAcquire(now)) return;
                    var slot = RendezvousKey.demandSlot(state.scope, state.nextSlotIndex++);
                    session.dhtGetItem(slot.publicKey(), slot.salt());
                }
                state.pendingSlotPoll = false;
            }
        }
    }

    private void rotateLegacySeed(double now, List<String> silentSeedIds, Set<String> hotSeeds,
                                  DhtBudget budget, Consumer<String> dhtAnnounceTorrentFn) {
        int n = silentSeedIds.size();
        for (int tried = 0; tried < n; tried++) {
            String candidate = silentSeedIds.get(Math.floorMod(legacyCursor++, n));
            if (hotSeeds.contains(candidate)) continue;
            if (!budget.tryAcquire(now)) return;
            dhtAnnounceTorrentFn.accept(candidate);
            nextLegacyRotationAt = now + LEGACY_ROTATION_INTERVAL;
            return;
        }
    }

    private static List<TcpEndpoint> resolveDemandTargets(ScopeSchedule state, String claimedIp, int claimedPort) {
        var targets = new ArrayList<TcpEndpoint>(4);
        var seen = new java.util.HashSet<String>();
        if (claimedIp != null && claimedPort > 0 && claimedPort <= 65535) {
            targets.add(new TcpEndpoint(claimedIp, claimedPort));
            seen.add(claimedIp + ":" + claimedPort);
        }
        // Prefer peers on demand:<scope> matching the advertised port first, then any remaining endpoints (e.g. NAT port remap).
        for (var p : state.demandPeers.values()) {
            if (claimedPort > 0 && p.port() != claimedPort) continue;
            if (seen.add(p.host() + ":" + p.port()) && targets.size() < 4) {
                targets.add(new TcpEndpoint(p.host(), p.port()));
            }
        }
        for (var p : state.demandPeers.values()) {
            if (seen.add(p.host() + ":" + p.port()) && targets.size() < 4) {
                targets.add(new TcpEndpoint(p.host(), p.port()));
            }
        }
        return targets;
    }
}
