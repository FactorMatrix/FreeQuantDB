package org.freequantdb.modules.query.service;

import org.freequantdb.interfaces.sdk.ManagementDomain;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.stereotype.Service;

import java.util.*;

/**
 * Publication quality rules consume scalar/vector reductions. Market rows never cross the process
 * boundary.
 */
@Service
public class MarketQuality implements ManagementDomain {
    record Window(String day, int naive, boolean outside) {}

    record Evidence(
            String asset,
            String frequency,
            boolean empty,
            List<String> nulls,
            Set<String> nullable,
            boolean duplicates,
            boolean checkUnits,
            boolean confirmed,
            Map<String, String> units,
            List<String> volumeUnits,
            List<String> amountUnits,
            List<String> priceUnits,
            List<String> nonfinite,
            Set<String> negative,
            Set<String> nonpositive,
            List<String> positiveFields,
            boolean ohlc,
            boolean sourceDates,
            boolean dailyConflict,
            String partition,
            Set<String> dates,
            Set<String> calendar,
            List<Window> windows,
            List<String> rules,
            Set<String> plugins) {}

    private final ObjectMapper mapper;

    public MarketQuality(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public Set<String> operations() {
        return Set.of("quality.market");
    }

    public Object handle(String operation, Map<String, Object> args) {
        return evaluate(mapper.convertValue(args, Evidence.class));
    }

    static Map<String, Object> evaluate(Evidence f) {
        var failures = new ArrayList<String>();
        if (f.empty()) failures.add("empty market package");
        for (String col : f.nulls())
            if (!f.nullable().contains(col)) failures.add("missing required market field: " + col);
        if (f.duplicates()) failures.add("duplicate primary key");
        int symbolPosition = failures.size();
        if (f.checkUnits() && !f.confirmed())
            failures.add(
                    "units are not confirmed; declare verified volume and amount units before"
                        + " publishing");
        if (!f.volumeUnits().contains(f.units().get("volume")))
            failures.add(
                    "unknown or incompatible volume unit for "
                            + f.asset()
                            + ": "
                            + quoted(f.units().get("volume")));
        if (!f.amountUnits().contains(f.units().get("amount")))
            failures.add("unknown amount unit: " + quoted(f.units().get("amount")));
        if (!f.priceUnits().contains(f.units().get("price")))
            failures.add(
                    "unknown or incompatible price unit for "
                            + f.asset()
                            + ": "
                            + quoted(f.units().get("price")));
        for (String col : f.nonfinite()) failures.add("nonfinite value: " + col);
        for (String col : f.positiveFields())
            if (f.nonpositive().contains(col)) failures.add("nonpositive " + col);
        if (!f.ohlc()) failures.add("invalid OHLC range");
        for (String col : List.of("volume", "amount", "open_interest"))
            if (f.negative().contains(col)) failures.add("negative " + col);
        if (!f.sourceDates())
            failures.add(
                    "missing reliable trading_dates metadata for minute records; never infer"
                        + " night-session dates");
        if (f.dailyConflict())
            failures.add("daily trading_date conflicts with source trading-date metadata");
        if (f.partition() != null && f.dates().stream().anyMatch(d -> !d.equals(f.partition())))
            failures.add(
                    "wrong trading_date partition (night sessions require reliable source"
                        + " trading_date)");
        var outside = new TreeSet<>(f.dates());
        outside.removeAll(f.calendar());
        if (!f.calendar().isEmpty() && !outside.isEmpty())
            failures.add(
                    "source trading dates outside declared calendar: ['"
                            + String.join("', '", outside)
                            + "']");
        for (var w : f.windows()) {
            for (int i = 0; i < w.naive(); i++)
                failures.add("declared sessions lack timezone: " + w.day());
            if (w.outside()) failures.add("records outside declared sessions: " + w.day());
        }
        var extensions = new ArrayList<Map<String, Object>>();
        for (String rule : f.rules()) {
            if (Set.of("ohlc", "nonnegative").contains(rule)) continue;
            if (f.plugins().contains(rule))
                extensions.add(Map.of("position", failures.size(), "name", rule));
            else failures.add("quality plugin unavailable: " + rule);
        }
        return Map.of("errors", failures, "symbolPosition", symbolPosition, "plugins", extensions);
    }

    private static String quoted(String value) {
        return value == null ? "None" : "'" + value + "'";
    }
}
