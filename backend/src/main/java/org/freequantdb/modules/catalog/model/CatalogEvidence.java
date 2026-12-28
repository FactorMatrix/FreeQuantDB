package org.freequantdb.modules.catalog.model;

import org.freequantdb.modules.catalog.service.CatalogPresentation;

import java.util.*;

/** Compare native Parquet and registered file evidence with the advertised contract. */
public final class CatalogEvidence {
    private CatalogEvidence() {}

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

    public static Map<String, Object> verify(Map<String, Object> p) {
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
            coverage = (observed.containsKey("data_days") || observed.containsKey("trading_days")) ? "verified" : "pending";
            if (observed.containsKey("instruments") && expected.containsKey("instruments")
                    && !Objects.equals(expected.get("instruments"), observed.get("instruments"))) {
                issues.add(
                        issue(
                                path,
                                "instruments",
                                "Parquet instruments differs",
                                expected.get("instruments"),
                                observed.get("instruments")));
                coverage = "mismatch";
            }
            Object expectedDays = expected.containsKey("data_days") ? expected.get("data_days") : expected.get("trading_days");
            Object observedDays = observed.containsKey("data_days") ? observed.get("data_days") : observed.get("trading_days");
            if (expectedDays != null && observedDays != null && !Objects.equals(expectedDays, observedDays)) {
                issues.add(
                        issue(
                                path,
                                "data_days",
                                "Parquet data_days differs",
                                expectedDays,
                                observedDays));
                coverage = "mismatch";
            }
            // In Catalog v6, expected start_date/end_date are full natural period bounds;
            // observed start_date/end_date are the actual first/last record dates inside the file.
            if (observed.get("start_date") instanceof String obsStart
                    && expected.get("start_date") instanceof String expStart
                    && obsStart.compareTo(expStart) < 0) {
                issues.add(
                        issue(
                                path,
                                "start_date",
                                "Parquet start_date falls before package natural period",
                                expStart,
                                obsStart));
                coverage = "mismatch";
            }
            if (observed.get("end_date") instanceof String obsEnd
                    && expected.get("end_date") instanceof String expEnd
                    && obsEnd.compareTo(expEnd) > 0) {
                issues.add(
                        issue(
                                path,
                                "end_date",
                                "Parquet end_date falls after package natural period",
                                expEnd,
                                obsEnd));
                coverage = "mismatch";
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
        } else if (local != null && current == null && Boolean.TRUE.equals(p.get("same_file")) && "available".equals(status)) {
            version = "current";
        }
        result.put("local_status", status);
        result.put("version_status", version);
        result.put("local_hash", local);
        return result;
    }
}
