package org.freequantdb.core.catalog;

import static org.freequantdb.core.catalog.CatalogManifest.require;
import static org.freequantdb.core.catalog.CatalogPresentation.*;

import org.freequantdb.core.management.ManagementDomain;
import org.springframework.stereotype.Service;

import java.util.*;

@Service
public class PublicationInputs implements ManagementDomain {
    public Set<String> operations() {
        return Set.of(
                "publication.index_source",
                "publication.schema",
                "publication.minute_index",
                "publication.statistics",
                "publication.reconstruct",
                "publication.input_days",
                "publication.migrate",
                "publication.migration_schema",
                "publication.destination");
    }

    public Object handle(String op, Map<String, Object> a) {
        return switch (op) {
            case "publication.index_source" -> indexSource(a);
            case "publication.schema" -> {
                require(
                        Objects.equals(a.get("expected"), a.get("actual")),
                        "Parquet fields must match the dataset index in order");
                require(
                        Boolean.TRUE.equals(a.get("strings")),
                        "The instrument column must contain strings");
                require(
                        Boolean.TRUE.equals(a.get("dates")),
                        "The time column must contain dates or timestamps with a time zone");
                yield true;
            }
            case "publication.minute_index" ->
                    "1m".equals(a.get("frequency"))
                            && !"event".equals(a.get("kind"))
                            && Boolean.TRUE.equals(a.get("supported"))
                            && Objects.equals(a.get("fields"), a.get("market_fields"))
                            && Objects.equals(a.get("keys"), a.get("market_keys"));
            case "publication.statistics" -> {
                var counts = object(a, "counts");
                require(
                        !counts.isEmpty() && !Boolean.TRUE.equals(a.get("empty_instrument")),
                        "Use a period state for empty data, and nonempty identifiers for published"
                                + " rows");
                var days = new TreeSet<>(counts.keySet());
                yield Map.of(
                        "start_date",
                        days.first(),
                        "end_date",
                        days.last(),
                        "rows",
                        a.get("rows"),
                        "instruments",
                        a.get("instruments"),
                        "trading_days",
                        days.size());
            }
            case "publication.reconstruct" -> {
                var expected = a.get("expected_version");
                require(
                        expected.equals(a.get("pyarrow")) && expected.equals(a.get("cpp")),
                        "Rollup requires PyArrow and Arrow C++ " + expected);
                require(
                        Boolean.TRUE.equals(a.get("name_matches"))
                                && Boolean.TRUE.equals(a.get("identity_matches")),
                        "Rollup staging name or target identity differs from the catalog");
                require(
                        Boolean.TRUE.equals(a.get("staging")),
                        "Rebuild into staging to preserve installed packages");
                require(Boolean.TRUE.equals(a.get("digest")), "Rollup target SHA-256 is required");
                yield true;
            }
            case "publication.input_days" -> {
                boolean matched = Boolean.TRUE.equals(a.get("schema_matches"));
                var period = a.get("period");
                var days = object(a, "groups");
                require(matched, "Rollup input schema differs: " + period);
                require(
                        !days.isEmpty()
                                && days.keySet().stream()
                                        .allMatch(
                                                d ->
                                                        d.compareTo((String) a.get("start")) >= 0
                                                                && d.compareTo(
                                                                                (String)
                                                                                        a.get(
                                                                                                "end"))
                                                                        <= 0),
                        "Rollup input dates do not match its period: " + period);
                yield true;
            }
            case "publication.migrate" -> {
                require(
                        Integer.valueOf(3).equals(a.get("schema_version"))
                                && a.get("entries") instanceof List<?>,
                        "Migration requires an original version 3 publication index");
                var entries = objects(a, "entries");
                int selected = -1;
                long version = 0;
                for (int i = 0; i < entries.size(); i++) {
                    var row = entries.get(i);
                    if (List.of("dataset", "frequency", "period").stream()
                            .anyMatch(k -> !Objects.equals(row.get(k), a.get(k)))) continue;
                    if (selected < 0 || number(row, "version") > version) {
                        selected = i;
                        version = number(row, "version");
                    }
                }
                require(
                        selected >= 0,
                        "No legacy publication matches the requested dataset, frequency and"
                                + " period");
                yield selected;
            }
            case "publication.migration_schema" -> {
                require(
                        Boolean.TRUE.equals(a.get("available")),
                        "Original dataset schema is unavailable");
                if (!Boolean.TRUE.equals(a.get("registered"))
                        || !Boolean.TRUE.equals(a.get("confirmed"))) yield "register";
                require(
                        Boolean.TRUE.equals(a.get("same")),
                        "The target dataset already has different publication metadata");
                yield "keep";
            }
            case "publication.destination" -> {
                require(
                        !Boolean.FALSE.equals(a.get("registered")),
                        "The canonical destination already contains an unregistered file");
                require(
                        !Boolean.FALSE.equals(a.get("current")),
                        "A newer local package revision is already active");
                yield true;
            }
            default -> throw new IllegalArgumentException("Unknown publication input operation");
        };
    }

    private static String indexSource(Map<String, Object> a) {
        var format = a.get("format");
        var proof = a.get("proof");
        boolean daily = "1d".equals(a.get("frequency"));
        var p = a.get("period");
        boolean day = p instanceof String period && period.length() == 8;
        if ("frame".equals(format))
            return "1m".equals(a.get("frequency")) && "none".equals(proof) && day
                    ? "period"
                    : "provided";
        if ("csv".equals(format)) {
            if (daily) return "column";
            if ("rows".equals(proof)) return "rows";
            require(
                    day,
                    "Minute CSV requires reliable external per-row trading_dates or an explicit"
                            + " single-day period");
            return "period";
        }
        if ("parquet".equals(format)) {
            if ("groups".equals(proof)) return "groups";
            if (daily) return "column";
            if ("rows".equals(proof)) return "rows";
            if (Boolean.TRUE.equals(a.get("embedded"))) return "embedded";
            require(
                    day,
                    "Minute Parquet requires a trading-day row-group index or explicit source"
                            + " dates");
            return "period";
        }
        if ("rollup".equals(format)) {
            if (daily) return "column";
            if (Boolean.TRUE.equals(a.get("embedded"))) return "embedded";
            require(day, "Minute rollup input has no trading-day index: " + p);
            return "period";
        }
        throw new IllegalArgumentException("Unknown publication input");
    }
}
