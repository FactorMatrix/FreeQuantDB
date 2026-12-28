package org.freequantdb.modules.catalog.model;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Compact user-facing transfer record shared by package detail, overview and download history. */
public final class TaskView {
    private TaskView() {}

    public static Map<String, Object> project(Object value) {
        if (!(value instanceof Map<?, ?> facts)) return null;
        var entry = (Map<?, ?>) facts.get("entry");
        var metrics = (Map<?, ?>) facts.get("metrics");
        var row = new LinkedHashMap<String, Object>();
        for (String field : List.of("id", "status", "reason", "progress", "attempts", "updated_at", "metrics", "kind", "origin"))
            row.put(field, facts.get(field));
        Object scope = entry.get("scope");
        if (scope == null && entry.get("dataset") instanceof String d) {
            Object f = entry.get("frequency");
            scope = f instanceof String s && !s.isEmpty() ? d + "/" + s : d;
        }
        row.put("scope", scope);
        row.put("version", entry.get("version"));
        Object date = entry.get("trading_date");
        row.put("date", date);
        row.put("period_kind", entry.containsKey("period_kind") ? entry.get("period_kind") : "day");
        row.put("period", entry.containsKey("period") ? entry.get("period") : "");
        for (String field : List.of("start_date", "end_date")) {
            Object endpoint = entry.get(field);
            row.put(field, endpoint == null || "".equals(endpoint) ? date : endpoint);
        }
        row.put("size", entry.get("size") == null ? metrics.get("native_size") : entry.get("size"));
        row.put("catalog_path", entry.get("file") instanceof String file && file.startsWith("data/")
                ? file.substring(5) + ".json" : null);
        return row;
    }
}
