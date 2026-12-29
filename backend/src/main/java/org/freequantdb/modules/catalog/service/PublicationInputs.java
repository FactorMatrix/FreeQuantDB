package org.freequantdb.modules.catalog.service;

import org.freequantdb.common.SdkOperation;

import static org.freequantdb.modules.catalog.model.CatalogManifest.require;
import static org.freequantdb.modules.catalog.service.CatalogPresentation.*;

import org.springframework.stereotype.Service;

import java.util.*;

@Service
public class PublicationInputs {

    @SdkOperation("publication.index_source")
    public Object publicationIndexSource(Map<String, Object> a) {
        return indexSource(a);
    }

    public Object publicationSchema(Map<String, Object> a) {
        require(
                Objects.equals(a.get("expected"), a.get("actual")),
                "Parquet fields must match the dataset index in order");
        require(
                Boolean.TRUE.equals(a.get("strings")),
                "The instrument column must contain strings");
        require(
                Boolean.TRUE.equals(a.get("dates")),
                "The time column must contain dates or timestamps with a time zone");
        return true;
    }

    public Object minuteIndex(Map<String, Object> a) {
        return "1m".equals(a.get("frequency"))
                                    && !"event".equals(a.get("kind"))
                                    && Boolean.TRUE.equals(a.get("supported"))
                                    && a.get("market_fields") instanceof List<?> shapes
                                    && shapes.contains(a.get("fields"))
                                    && Objects.equals(a.get("keys"), a.get("market_keys"));
    }

    public Object publicationStatistics(Map<String, Object> a) {
        var counts = object(a, "counts");
        require(
                !counts.isEmpty() && !Boolean.TRUE.equals(a.get("empty_instrument")),
                "Use a period state for empty data, and nonempty identifiers for published"
                        + " rows");
        var days = new TreeSet<>(counts.keySet());
        var stats = new LinkedHashMap<String, Object>();
        stats.put("start_date", days.first());
        stats.put("end_date", days.last());
        stats.put("rows", a.get("rows"));
        if (a.get("instruments") != null) stats.put("instruments", a.get("instruments"));
        stats.put("data_days", days.size());
        return stats;
    }

    @SdkOperation("publication.input_days")
    public Object inputDays(Map<String, Object> a) {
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
        return true;
    }

    private static String indexSource(Map<String, Object> a) {
        var format = a.get("format");
        var proof = a.get("proof");
        boolean daily = Boolean.TRUE.equals(a.get("daily"));
        var p = a.get("period");
        boolean day = p instanceof String period && period.length() == 8;
        if ("frame".equals(format))
            return !daily && "none".equals(proof) && day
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
            if ("row_order".equals(proof)) return "row_order";
            if (daily) return "column";
            if (Boolean.TRUE.equals(a.get("embedded"))) return "embedded";
            require(day, "Minute rollup input has no trading-day index: " + p);
            return "period";
        }
        throw new IllegalArgumentException("Unknown publication input");
    }
}
