package org.freequantdb.modules.catalog.model;

import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.catalog.service.CatalogPresentation;

import org.springframework.stereotype.Service;

import java.util.*;

/** Compare native Parquet and registered file evidence with the advertised contract. */
@Service
public class CatalogEvidence implements ManagementDomain {
    public Set<String> operations() {
        return Set.of("catalog.verify", "catalog.versions");
    }

    public Object handle(String operation, Map<String, Object> a) {
        var rows = CatalogPresentation.objects(a, "packages");
        return switch (operation) {
            case "catalog.verify" -> rows.stream().map(CatalogEvidence::verify).toList();
            case "catalog.versions" -> rows.stream().map(CatalogEvidence::version).toList();
            default -> throw new IllegalArgumentException("Unknown catalog evidence operation");
        };
    }

    private static Map<String, Object> issue(
            Object path, String code, String message, Object expected, Object observed) {
        var m = new LinkedHashMap<String, Object>();
        m.put("path", path);
        m.put("code", code);
        m.put("message", message);
        m.put("expected", expected);
        m.put("observed", observed);
        return m;
    }

    static Map<String, Object> verify(Map<String, Object> p) {
        var path = p.get("path");
        var expected = CatalogPresentation.object(p, "expected");
        var observed = CatalogPresentation.object(p, "observed");
        var issues = new ArrayList<Map<String, Object>>();
        String local = "available", coverage = "pending";
        if ("missing".equals(p.get("read"))) local = "missing";
        else if ("invalid".equals(p.get("read"))) {
            local = "invalid";
            issues.add(issue(path, "parquet", (String) p.get("error"), expected, observed));
        } else {
            for (String key : List.of("size_bytes", "fields", "rows"))
                if (!Objects.equals(expected.get(key), observed.get(key)))
                    issues.add(
                            issue(
                                    path,
                                    key,
                                    "Parquet " + key + " differs",
                                    expected.get(key),
                                    observed.get(key)));
            coverage = observed.containsKey("trading_days") ? "verified" : "pending";
            for (String key : List.of("instruments", "trading_days", "start_date", "end_date")) {
                if (observed.containsKey(key)
                        && !Objects.equals(expected.get(key), observed.get(key))) {
                    issues.add(
                            issue(
                                    path,
                                    key,
                                    "Parquet " + key + " differs",
                                    expected.get(key),
                                    observed.get(key)));
                    coverage = "mismatch";
                }
            }
            if (p.get("error") instanceof String error && !error.isEmpty()) {
                issues.add(issue(path, "coverage", error, null, null));
                coverage = "error";
            }
            if (!issues.isEmpty()) local = "invalid";
        }
        if (p.get("magnet_error") instanceof String error && !error.isEmpty())
            issues.add(issue(p.get("descriptor"), "magnet", error, null, null));
        return Map.of("local_status", local, "coverage_status", coverage, "issues", issues);
    }

    public static Map<String, Object> version(Map<String, Object> p) {
        var local = p.get("local_hash");
        var current = p.get("info_hash");
        var status = p.get("local_status");
        String version = "unknown";
        var result = new LinkedHashMap<String, Object>();
        if (local != null && current != null) {
            if (Boolean.TRUE.equals(p.get("same_file"))) {
                if (!local.equals(current)) {
                    status = "new_version";
                    version = "new_version";
                } else if ("available".equals(status)) version = "current";
            } else if (!local.equals(current) && "available".equals(status)) {
                status = "invalid";
                result.put(
                        "issue",
                        issue(
                                p.get("file"),
                                "unverified_version",
                                "The changed local file has no verified package identity.",
                                current,
                                null));
            }
        }
        result.put("local_status", status);
        result.put("version_status", version);
        result.put("local_hash", local);
        return result;
    }
}
