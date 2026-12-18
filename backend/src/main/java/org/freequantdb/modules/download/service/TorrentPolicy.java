package org.freequantdb.modules.download.service;

import org.freequantdb.interfaces.sdk.ManagementDomain;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.springframework.stereotype.Service;

@Service
public class TorrentPolicy implements ManagementDomain {
    @Override
    public Set<String> operations() {
        return Set.of("bt.discovery", "bt.seed_lookup", "bt.download_lookup", "bt.metadata_guard");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "bt.discovery" -> discovery(args);
            case "bt.seed_lookup" -> seedLookup(args);
            case "bt.download_lookup" -> downloadLookup(args);
            case "bt.metadata_guard" -> metadataGuard(args);
            default -> throw new IllegalArgumentException("Unknown BitTorrent policy operation");
        };
    }

    private static boolean enabled(Map<String, Object> row, String key) {
        return Boolean.TRUE.equals(row.get(key));
    }

    private static double number(Map<String, Object> row, String key) {
        return ((Number) row.get(key)).doubleValue();
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> rows(Map<String, Object> args) {
        return (List<Map<String, Object>>) args.get("rows");
    }

    private static Map<String, Boolean> discovery(Map<String, Object> args) {
        boolean enabled = enabled(args, "enabled");
        boolean mapPorts = enabled && enabled(args, "non_loopback");
        return Map.of("enable_dht", enabled, "enable_lsd", false, "enable_upnp", mapPorts, "enable_natpmp", mapPorts);
    }

    private static Map<String, Object> seedLookup(Map<String, Object> args) {
        double earliest = Double.POSITIVE_INFINITY;
        Map<String, Object> chosen = null;
        for (Map<String, Object> row : rows(args)) {
            double due = number(row, "last") + number(args, enabled(row, "demand") ? "retry" : "idle");
            if (due < earliest) {
                earliest = due;
                chosen = row;
            }
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("check_at", Double.isFinite(earliest) ? earliest : null);
        result.put("selected", chosen != null && number(args, "now") >= earliest ? chosen.get("id") : null);
        return result;
    }

    private static Map<String, Object> downloadLookup(Map<String, Object> args) {
        double now = number(args, "now");
        boolean discovery = enabled(args, "discovery");
        double interval = number(args, "retry");
        Map<String, Double> retries = new LinkedHashMap<>();
        List<String> connect = new ArrayList<>();
        String selected = null;
        double earliest = Double.POSITIVE_INFINITY;
        for (Map<String, Object> row : rows(args)) {
            String id = (String) row.get("id");
            boolean metadata = enabled(row, "metadata_pending");
            if (enabled(row, "seeding") && !metadata) continue;
            connect.add(id);
            if (!discovery || !(number(row, "peers") == 0 || metadata && !enabled(row, "has_metadata"))) continue;
            double due;
            if (row.get("retry_at") instanceof Number stamp) {
                due = stamp.doubleValue();
            } else {
                due = now + interval;
                retries.put(id, due);
            }
            if (now >= due && (due < earliest || (due == earliest && (selected == null || id.compareTo(selected) < 0)))) {
                selected = id;
                earliest = due;
            }
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("connect", connect);
        result.put("retries", retries);
        result.put("announce", now >= number(args, "next") ? selected : null);
        return result;
    }

    private static Map<String, Boolean> metadataGuard(Map<String, Object> args) {
        if (number(args, "downloaded") > 0) {
            throw new IllegalArgumentException("Payload arrived before metadata validation");
        }
        boolean privateTorrent = enabled(args, "private");
        return Map.of("restrict_trackers", privateTorrent,
                "keep_connection", enabled(args, "guarded") && !privateTorrent);
    }
}
