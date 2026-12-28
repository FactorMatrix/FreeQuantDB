package org.freequantdb.modules.validation.service;

import org.freequantdb.infrastructure.parquet.ParquetJson;

import org.apache.parquet.example.data.Group;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** Physical observations for a single source day, graded by the shared market rules. */
final class MarketDayQuality {
    record Session(String start, String end) {}
    record Spec(String asset, Set<String> nullable, boolean checkUnits, boolean confirmed,
                Map<String, String> units, List<String> volumeUnits, List<String> amountUnits, List<String> priceUnits,
                List<String> positiveFields, Set<String> calendar, Map<String, List<Session>> sessions,
                Map<String, String> symbolPatterns, List<String> rules, Set<String> plugins) {}
    record Key(String symbol, long time) {}
    private record Window(Instant first, Instant last) {}

    private final String day;
    private final boolean daily;
    private final Spec spec;
    private final List<String> fields;
    private final int open, high, low, close;
    private final long epoch;
    private final List<Window> windows = new ArrayList<>();
    private final Set<String> nulls = new LinkedHashSet<>(), nonfinite = new LinkedHashSet<>();
    private final Set<String> negative = new HashSet<>(), nonpositive = new HashSet<>();
    private final Map<String, Boolean> knownSymbols;
    private final Map<String, Pattern> patterns;
    private final boolean hasSessions;
    private final int naive;
    private boolean outside, conflict, ohlc = true;
    private String invalidSymbol;
    private long invalidPosition;
    private Key last;
    long rows;

    MarketDayQuality(String day, boolean daily, Spec spec, List<String> fields,
                     Map<String, Boolean> knownSymbols, Map<String, Pattern> patterns) {
        this.day = day;
        this.daily = daily;
        this.spec = spec;
        this.fields = fields;
        this.knownSymbols = knownSymbols;
        this.patterns = patterns;
        epoch = java.time.LocalDate.parse(day).toEpochDay();
        open = fields.indexOf("open");
        high = fields.indexOf("high");
        low = fields.indexOf("low");
        close = fields.indexOf("close");
        var sessions = daily ? List.<Session>of() : spec.sessions().getOrDefault(day, List.of());
        hasSessions = !sessions.isEmpty();
        int withoutTimezone = 0;
        for (var session : sessions) {
            try {
                windows.add(new Window(OffsetDateTime.parse(session.start()).toInstant(),
                        OffsetDateTime.parse(session.end()).toInstant()));
            } catch (DateTimeParseException error) {
                withoutTimezone++;
            }
        }
        naive = withoutTimezone;
    }

    void add(Group row, Key key) {
        if (last != null && marketOrder(last, key, false) >= 0) {
            if (last.equals(key)) throw new IllegalArgumentException("Duplicate keys stored in physical market data");
            throw new IllegalArgumentException("Physical market primary keys are not sorted within a trading day");
        }
        last = key;
        if (invalidSymbol == null && !knownSymbols.computeIfAbsent(key.symbol(), this::validSymbol)) {
            invalidSymbol = key.symbol();
            invalidPosition = rows;
        }
        if (daily) conflict |= key.time() != epoch;
        else if (hasSessions && !outside) {
            Instant time = ParquetJson.instant(key.time(), org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit.MICROS);
            outside = windows.stream().noneMatch(w -> !time.isBefore(w.first()) && !time.isAfter(w.last()));
        }
        for (int i = 2; i < fields.size(); i++) {
            String field = fields.get(i);
            double value = numeric(row, i);
            if (Double.isNaN(value)) nulls.add(field);
            else {
                if (!Double.isFinite(value)) nonfinite.add(field);
                if (value < 0) negative.add(field);
                if (value <= 0) nonpositive.add(field);
            }
        }
        if (ohlc) {
            double o = numeric(row, open), h = numeric(row, high), l = numeric(row, low), c = numeric(row, close);
            ohlc = !(h < extreme(o, c, l, true) || l > extreme(o, c, h, false));
        }
        rows++;
    }

    private boolean validSymbol(String value) {
        int dot = value.lastIndexOf('.');
        var pattern = dot < 0 ? null : patterns.get(value.substring(dot + 1));
        return pattern != null && pattern.matcher(value.substring(0, dot)).matches();
    }

    Map<String, Object> validate() {
        var evidence = new MarketQuality.Evidence(spec.asset(), daily ? "1d" : "1m", rows == 0,
                fields.stream().filter(nulls::contains).toList(), spec.nullable(), false, spec.checkUnits(),
                spec.confirmed(), spec.units(), spec.volumeUnits(), spec.amountUnits(), spec.priceUnits(),
                fields.stream().filter(nonfinite::contains).toList(), negative, nonpositive, spec.positiveFields(),
                ohlc, true, conflict, day, Set.of(day), spec.calendar(),
                hasSessions ? List.of(new MarketQuality.Window(day, naive, outside)) : List.of(),
                spec.rules(), spec.plugins());
        Map<String, Object> result = MarketQuality.evaluate(evidence);
        @SuppressWarnings("unchecked")
        var errors = (List<String>) result.get("errors");
        if (invalidSymbol != null) {
            errors.add((int) result.get("symbolPosition"), "row " + invalidPosition + ": Invalid " + spec.asset()
                    + " instrument code or suffix: '" + invalidSymbol + "'");
        }
        if (!errors.isEmpty()) throw new IllegalArgumentException(String.join("; ", errors));
        return result;
    }

    static int marketOrder(Key a, Key b, boolean dateFirst) {
        int first = dateFirst ? Long.compare(a.time(), b.time()) : a.symbol().compareTo(b.symbol());
        return first != 0 ? first : dateFirst ? a.symbol().compareTo(b.symbol()) : Long.compare(a.time(), b.time());
    }

    private static double numeric(Group row, int column) {
        return row.getFieldRepetitionCount(column) == 0 ? Double.NaN : row.getDouble(column, 0);
    }

    static double extreme(double a, double b, double c, boolean maximum) {
        double missing = maximum ? Double.NEGATIVE_INFINITY : Double.POSITIVE_INFINITY;
        a = Double.isNaN(a) ? missing : a;
        b = Double.isNaN(b) ? missing : b;
        c = Double.isNaN(c) ? missing : c;
        return maximum ? Math.max(a, Math.max(b, c)) : Math.min(a, Math.min(b, c));
    }

    static Map<String, Pattern> patterns(Spec spec) {
        var result = new HashMap<String, Pattern>();
        spec.symbolPatterns().forEach((venue, code) -> result.put(venue, Pattern.compile(code)));
        return result;
    }
}
