package org.freequantdb.modules.easytier.service;

import java.util.*;

/** Batch peer changes from the private supervisor pipe, after listener authorization. */
public final class EasyTierIsolatedWorker {
    private EasyTierIsolatedWorker() {}

    public record Peer(String ip, int port) {
        static Peer parse(Object ip, Object port) {
            return new Peer(EasyTierIsolation.format(EasyTierIsolation.number(ip)), EasyTierProcess.port(port));
        }

        Map<String,Object> node() {
            return Map.of("ip",ip,"port",port,"note","","enabled",true);
        }
    }

    public static List<Map<String,Object>> peers(List<Map<String,Object>> previous, Map<?,?> changes) {
        var peers = new LinkedHashSet<Peer>();
        for (var row : previous) peers.add(Peer.parse(row.get("ip"),row.get("port")));
        if (changes.containsKey("ip")) peers.add(Peer.parse(changes.get("ip"),changes.get("port")));
        else if (!changes.isEmpty()) {
            for (String direction : List.of("remove","add")) {
                if (!(changes.get(direction) instanceof List<?> endpoints))
                    throw new IllegalArgumentException("Expected a complete peer batch");
                for (var raw : endpoints) {
                    if (!(raw instanceof List<?> values) || values.size() != 2)
                        throw new IllegalArgumentException("Invalid overlay endpoint");
                    var peer = Peer.parse(values.get(0),values.get(1));
                    if (direction.equals("remove")) peers.remove(peer);
                    else peers.add(peer);
                }
            }
        }
        return peers.stream().map(Peer::node).toList();
    }

    public static Map<String, Object> events(List<?> rows, Set<Object> pending) {
        var events = new ArrayList<>();
        for (Object row : rows) {
            var task = (Map<?, ?>) row;
            Object status = task.get("status");
            if (!Set.of("complete", "failed", "paused", "cancelled").contains(status)) continue;
            var event = new LinkedHashMap<String, Object>();
            event.put("info_hash", task.get("id"));
            for (String name : List.of("status", "reason", "metrics")) event.put(name, task.get(name));
            events.add(event);
            if (!"complete".equals(status)) return Map.of("events", events, "error", "EasyTier download did not complete");
            pending.remove(task.get("id"));
        }
        return Map.of("events", events);
    }
}
