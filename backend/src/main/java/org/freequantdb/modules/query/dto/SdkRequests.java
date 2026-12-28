package org.freequantdb.modules.query.dto;

import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.query.service.QuerySelection;

import org.springframework.stereotype.Service;

import java.util.*;

/** Public SDK request normalization, schema fallback and transfer outcomes. */
@Service
public class SdkRequests {

    @SdkOperation("sdk.options")
    public Object sdkOptions(Map<String, Object> a) {
        return options(a);
    }

    @SdkOperation("sdk.aliasName")
    public Object sdkAliasname(Map<String, Object> a) {
        return aliasName(a.get("name"));
    }

    @SdkOperation("sdk.alias")
    public Object sdkAlias(Map<String, Object> a) {
        return alias((String)a.get("dataset"), (String)a.get("frequency"),
                a.get("frequencies") instanceof Collection<?> frequencies ? frequencies : null);
    }

    private static Object options(Map<String, Object> a) {
        if (!(a.get("background") instanceof Boolean))
            throw new IllegalArgumentException("background must be a boolean");
        if (!(a.get("auto") instanceof Boolean) || !(a.get("partial") instanceof Boolean))
            throw new IllegalArgumentException("auto_download and allow_partial must be booleans");
        if (a.get("timeout") != null) {
            double seconds = Double.NaN;
            if (a.get("timeout") instanceof String literal) {
                try {
                    seconds = Double.parseDouble(literal);
                } catch (NumberFormatException ignored) {
                }
            }
            if (!Double.isFinite(seconds) || seconds < 0)
                throw new IllegalArgumentException(
                        "timeout must be a nonnegative number of seconds or None");
        }
        return Map.of(
                "lookupAlias", a.get("dataset") instanceof String name && !name.contains("/"));
    }

    public static String aliasName(Object value) {
        if (!(value instanceof String name) || name.isEmpty() || name.contains("/"))
            throw new IllegalArgumentException("Alias must be a nonempty name without slashes");
        return name;
    }

    public record Alias(String dataset, String frequency) {
        public String scope() { return frequency == null || frequency.isEmpty() ? dataset : dataset + "/" + frequency; }
    }

    public static Alias alias(String dataset, String frequency, Collection<?> frequencies) {
        if (frequency == null || frequencies != null && !frequencies.contains(frequency))
            throw new IllegalArgumentException("Alias frequency is not declared by its dataset");
        CatalogManifest.validateScope(frequency.isEmpty() ? dataset : dataset + "/" + frequency);
        return new Alias(dataset, frequency);
    }

    public record Window(String dataset, String frequency, String start, String end) {
        public String scope() { return frequency == null || frequency.isEmpty() ? dataset : dataset + "/" + frequency; }
    }

    public static Window request(String scope, String start, String end) {
        String valid = CatalogManifest.validateScope(scope);
        QuerySelection.checkBounds(start, end);
        String[] parts = valid.split("/", -1);
        if (parts.length == 4) {
            return new Window(String.join("/", parts[0], parts[1], parts[2]), parts[3], start, end);
        }
        return new Window(valid, "", start, end);
    }

    public static String transferError(Map<String,Object> transfer, String scope) {
        Object status = transfer.get("status");
        if (!"timeout".equals(status) && !"failed".equals(status)) return null;
        var details = new ArrayList<String>();
        for (Object value : (Collection<?>) transfer.getOrDefault("tasks",List.of())) {
            if (value instanceof Map<?, ?> t
                    && Set.of("paused", "failed", "cancelled").contains(t.get("status"))) {
                Object reason = t.get("reason");
                details.add(
                        t.get("id")
                                + " ("
                                + (reason == null || "".equals(reason)
                                        ? t.get("status")
                                        : reason)
                                + ")");
            }
        }
        if (details.isEmpty())
            details.addAll(
                    ((Collection<?>) transfer.get("task_ids")).stream().map(String::valueOf).toList());
        return
                "Download "
                        + status
                        + " for "
                        + scope
                        + ": "
                        + String.join(", ", details);
    }
}
