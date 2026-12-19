package org.freequantdb.modules.query.model;

import org.freequantdb.common.SdkOperation;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.stereotype.Service;

import java.util.*;

/**
 * Validate runtime descriptors against the declared market formats; return canonical column
 * ordering.
 */
@Service
public class MarketContract {
    record Shape(
            String id,
            String timezone,
            String marketTimezone,
            List<String> allowed,
            List<String> frequencies,
            String frequency,
            Map<String, String> fields,
            List<String> keys,
            Map<String, Map<String, String>> perFrequency,
            Map<String, List<Map<String, String>>> variants,
            boolean unitFlag,
            String meaning,
            String dateRule) {}

    private final ObjectMapper mapper;

    public MarketContract(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @SdkOperation("query.catalogShape")
    public String catalogShape(Map<String, Object> args) {
        return catalogShape(mapper.convertValue(args, Catalog.class));
    }

    @SdkOperation("query.marketKeys")
    public List<String> marketKeys(Map<String, Object> args) {
        return List.of("instrument", "1d".equals(args.get("frequency")) ? "trading_date" : "datetime");
    }

    @SdkOperation("quality.schema")
    public Object qualitySchema(Map<String, Object> args) {
        var s = mapper.convertValue(args, Shape.class);
        if (!s.marketTimezone().equals(s.timezone()))
            throw new IllegalArgumentException(
                    "Market dataset " + s.id() + " requires timezone " + s.marketTimezone());
        if (!s.allowed().containsAll(s.frequencies()))
            throw new IllegalArgumentException(
                    "Market dataset "
                            + s.id()
                            + " supports frequencies "
                            + String.join(", ", s.allowed()));
        if (!s.frequencies().contains(s.frequency()))
            throw new IllegalArgumentException("Concrete schema frequency is not declared");
        var fields = canonical(s, s.frequency(), s.fields());
        if (fields == null)
            throw new IllegalArgumentException(
                    "Market "
                            + s.frequency()
                            + " schema fields, order and types must match the strict contract");
        if (!s.keys()
                .equals(
                        List.of(
                                "instrument",
                                s.frequency().equals("1d") ? "trading_date" : "datetime")))
            throw new IllegalArgumentException(
                    "Market primary key must contain instrument and the declared time column");
        var per = new LinkedHashMap<String, Object>();
        s.perFrequency()
                .forEach(
                        (frequency, columns) -> {
                            var candidate = canonical(s, frequency, columns);
                            if (!s.frequencies().contains(frequency)
                                    || candidate == null
                                    || (frequency.equals(s.frequency())
                                            && !candidate.equals(fields)))
                                throw new IllegalArgumentException(
                                        "Invalid frequency-specific market contract: " + frequency);
                            per.put(frequency, candidate);
                        });
        if (!s.unitFlag())
            throw new IllegalArgumentException("units_confirmed must be a boolean declaration");
        if (s.meaning().isBlank() || s.dateRule().isBlank())
            throw new IllegalArgumentException(
                    "Timestamp semantics and reliable trading-date basis must be declared");
        if (Boolean.FALSE.equals(args.get("provenance"))) throw new IllegalArgumentException("Source and redistribution license must be explicit");
        return Map.of("fields", fields, "perFrequency", per);
    }

    public record Catalog(
            String kind,
            String frequency,
            boolean declared,
            boolean adapt,
            List<String> keys,
            List<String> expectedKeys,
            List<String> published,
            List<String> current,
            List<List<String>> alternatives) {}

    private static boolean marketKind(String kind) {
        return !"event".equals(kind);
    }

    public static String catalogShape(Catalog c) {
        if (!c.declared()
                || !marketKind(c.kind())
                || (c.keys() != null && !c.keys().equals(c.expectedKeys()))) return "descriptor";
        if (c.published().equals(c.current())) return "current";
        if ((c.adapt() || "1m".equals(c.frequency())) && c.alternatives().contains(c.published()))
            return "variant";
        return "descriptor";
    }

    private static Map<String, String> canonical(
            Shape schema, String frequency, Map<String, String> fields) {
        for (var format : schema.variants().getOrDefault(frequency, List.of()))
            if (format.equals(fields)) return format;
        return null;
    }
}
