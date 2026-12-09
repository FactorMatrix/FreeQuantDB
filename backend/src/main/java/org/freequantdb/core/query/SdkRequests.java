package org.freequantdb.core.query;

import org.freequantdb.core.catalog.CatalogManifest;
import org.freequantdb.core.management.ManagementDomain;
import org.springframework.stereotype.Service;

import java.util.*;

/** Public SDK request normalization, schema fallback and transfer outcomes. */
@Service
public class SdkRequests implements ManagementDomain {
    public Set<String> operations() {
        return Set.of(
                "sdk.options",
                "sdk.aliasName",
                "sdk.alias",
                "sdk.request",
                "sdk.descriptor",
                "sdk.transfer");
    }

    public Object handle(String operation, Map<String, Object> a) {
        return switch (operation) {
            case "sdk.options" -> options(a);
            case "sdk.aliasName" -> aliasName(a.get("name"));
            case "sdk.alias" -> alias(a);
            case "sdk.request" -> request(a);
            case "sdk.descriptor" -> descriptor(a);
            case "sdk.transfer" -> transfer(a);
            default -> throw new IllegalArgumentException("Unknown SDK operation");
        };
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

    private static Object aliasName(Object value) {
        if (!(value instanceof String name) || name.isEmpty() || name.contains("/"))
            throw new IllegalArgumentException("Alias must be a nonempty name without slashes");
        return name;
    }

    private static Object alias(Map<String, Object> a) {
        if (a.get("frequencies") instanceof Collection<?> frequencies
                && !frequencies.contains(a.get("frequency")))
            throw new IllegalArgumentException("Alias frequency is not declared by its dataset");
        return Map.of("dataset", a.get("dataset"), "frequency", a.get("frequency"));
    }

    private static Object request(Map<String, Object> a) {
        Object scope = a.get("dataset");
        if (scope instanceof String raw) {
            if (!raw.contains("/") && a.get("alias") instanceof Map<?, ?> alias)
                raw = alias.get("dataset") + "/" + alias.get("frequency");
            if (raw.chars().filter(c -> c == '/').count() == 2) raw += "/1d";
            scope = raw;
        }
        var identity = CatalogManifest.identity(scope);
        String start = (String) a.get("start"), end = (String) a.get("end");
        QuerySelection.checkBounds(start, end);
        var result = new LinkedHashMap<String, Object>();
        result.put("dataset", identity.get("dataset"));
        result.put("frequency", identity.get("frequency"));
        result.put("start", start);
        result.put("end", end);
        return result;
    }

    private static Object descriptor(Map<String, Object> a) {
        if (Boolean.TRUE.equals(a.get("registered"))) return Map.of("source", "registered");
        String name = (String) a.get("dataset");
        if (((Collection<?>) a.get("contracts")).contains(name)) {
            var parts = name.split("/");
            return Map.of("source", "builtin", "market", parts[0], "asset", parts[1]);
        }
        if (Boolean.TRUE.equals(a.get("required")))
            throw new IllegalArgumentException("No market query contract for " + name);
        return Map.of("source", "generic");
    }

    private static Object transfer(Map<String, Object> a) {
        boolean tasks = Boolean.TRUE.equals(a.get("hasTasks"));
        var status = a.get("status");
        var result = new LinkedHashMap<String, Object>();
        result.put("wait", tasks && !Boolean.TRUE.equals(a.get("background")));
        result.put("grade", "complete".equals(status));
        result.put("recheck", tasks);
        boolean failed =
                Boolean.TRUE.equals(a.get("reading"))
                        && ("timeout".equals(status) || "failed".equals(status));
        result.put("needsDetails", failed && !a.containsKey("tasks"));
        String error = null;
        if (failed && a.containsKey("tasks")) {
            var details = new ArrayList<String>();
            for (Object value : (Collection<?>) a.get("tasks")) {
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
                        ((Collection<?>) a.get("ids")).stream().map(String::valueOf).toList());
            error =
                    "Download "
                            + status
                            + " for "
                            + a.get("scope")
                            + ": "
                            + String.join(", ", details);
        }
        result.put("error", error);
        return result;
    }
}
