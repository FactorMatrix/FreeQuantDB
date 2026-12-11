package org.freequantdb.core.query;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.freequantdb.core.management.ManagementDomain;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** Own market field sets and dataset registration. Custom registries supply exchange and unit declarations. */
@Service
public final class MarketDefinitions implements ManagementDomain {
    private static final Pattern DATASET = Pattern.compile("[a-z][a-z0-9_-]*(/[a-z][a-z0-9_-]*){2}");
    private static final Pattern FREQUENCY = Pattern.compile("[a-z0-9_-]+");
    private final List<?> limitAssets;
    private final Map<?, ?> fields;
    private final Map<?, ?> markets;
    private final Map<?, ?> minuteExtensions;

    public MarketDefinitions(ObjectMapper mapper) throws IOException {
        try (var resource = MarketDefinitions.class.getResourceAsStream("/org/freequantdb/core/market-contracts.json")) {
            Map<String, Object> data = mapper.readValue(resource, new TypeReference<>() {});
            limitAssets = (List<?>) data.get("price_limit_assets");
            fields = (Map<?, ?>) data.get("fields");
            markets = (Map<?, ?>) data.get("markets");
            minuteExtensions = (Map<?, ?>) data.get("minute_extensions");
        }
    }

    public boolean supports(String dataset, Object frequency) {
        if (dataset == null || !DATASET.matcher(dataset).matches()) return false;
        var parts = dataset.split("/");
        return markets.get(parts[0]) instanceof Map<?, ?> market
                && market.get("assets") instanceof Map<?, ?> assets
                && assets.get(parts[1]) instanceof Map<?, ?> spec
                && ((List<?>) spec.get("data_types")).contains(parts[2])
                && ((List<?>) spec.get("frequencies")).contains(frequency);
    }

    public boolean usesMinuteIndex(Map<String, Object> index) {
        if (!"1m".equals(index.get("frequency")) || "event".equals(index.get("kind"))) return false;
        if (!(markets.get(index.get("market")) instanceof Map<?, ?> market)
                || !(market.get("assets") instanceof Map<?, ?> assets)
                || !(assets.get(index.get("asset")) instanceof Map<?, ?> spec)
                || !((List<?>) spec.get("frequencies")).contains("1m")
                || !((List<?>) spec.get("data_types")).contains(index.get("data_type"))) return false;
        var variants = contractVariants("1m", (String) index.get("asset"));
        return variants.stream().anyMatch(shape -> List.copyOf(shape.keySet()).equals(index.get("fields")))
                && "instrument".equals(index.get("instrument_column")) && "datetime".equals(index.get("time_column"));
    }

    @SuppressWarnings("unchecked")
    Map<String, String> columns(String frequency, String asset, boolean limits) {
        return (Map<String, String>) fields.get(form(frequency, asset, limits));
    }

    boolean supportsLimits(String asset) { return limitAssets.contains(asset); }

    boolean hasMinuteExtensions(String asset) { return minuteExtensions.containsKey(asset); }

    private String form(String frequency, String asset, boolean limits) {
        if ("1m".equals(frequency)) return "minute";
        if (!"1d".equals(frequency)) throw new IllegalArgumentException("Market format supports 1d or 1m");
        if ("future".equals(asset)) return "futures";
        return limits && supportsLimits(asset) ? "limits" : "daily";
    }

    @Override public Set<String> operations() {
        return Set.of("query.contract", "query.contractVariants", "schema.parts", "schema.base", "schema.version", "schema.frequency",
                "schema.minute_view", "schema.refresh");
    }

    @Override public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "query.contract" -> form((String) args.get("frequency"), (String) args.get("asset"), Boolean.TRUE.equals(args.get("limits")));
            case "query.contractVariants" -> contractVariants((String) args.get("frequency"), (String) args.get("asset"));
            case "schema.parts" -> {
                if (!(args.get("id") instanceof String id) || !DATASET.matcher(id).matches())
                    throw new IllegalArgumentException("Dataset id must be market/asset/data_type");
                yield List.of(id.split("/"));
            }
            case "schema.version" -> {
                if (!(args.get("version") instanceof Number v) || v.doubleValue() != 2) throw new IllegalArgumentException("Unsupported market format version");
                if (!(args.get("frequencies") instanceof List<?> items) || items.isEmpty() ||
                        items.stream().anyMatch(item -> !(item instanceof String s) || !FREQUENCY.matcher(s).matches()))
                    throw new IllegalArgumentException("Invalid frequency");
                yield true;
            }
            case "schema.frequency" -> {
                String active = (String) args.get("active");
                String frequency = active != null && !active.isEmpty() ? active : Boolean.TRUE.equals(args.get("daily")) ? "1d" : "1m";
                if (args.containsKey("requested") && !((List<?>) args.get("frequencies")).contains(args.get("requested")))
                    throw new IllegalArgumentException("Frequency not declared in dataset: " + args.get("requested"));
                yield frequency;
            }
            case "schema.base" -> base(args);
            case "schema.minute_view" -> minuteView(args);
            case "schema.refresh" -> {
                var changes = (List<?>) args.get("changes");
                if (Set.of("fields", "frequency_fields").containsAll(changes)) yield true;
                yield "cn/index/base".equals(args.get("id"))
                        && List.of("1d").equals(args.get("previousFrequencies"))
                        && List.of("1d", "1m").equals(args.get("frequencies"))
                        && Set.of("fields", "frequency_fields", "frequencies").containsAll(changes);
            }
            default -> throw new IllegalArgumentException("Unknown market definition operation");
        };
    }

    @SuppressWarnings("unchecked")
    List<Map<String,String>> contractVariants(String frequency, String asset) {
        var basic = columns(frequency, asset, false);
        if ("1m".equals(frequency) && minuteExtensions.get(asset) instanceof Map<?, ?> extension) {
            var extended = new LinkedHashMap<>(basic);
            extended.putAll((Map<String,String>) extension);
            return List.of(basic, extended);
        }
        if ("1d".equals(frequency) && supportsLimits(asset))
            return List.of(basic, columns(frequency, asset, true));
        return List.of(basic);
    }

    private Map<String, Object> minuteView(Map<String, Object> args) {
        boolean historical = "hash".equals(args.get("action"));
        var update = new LinkedHashMap<String, Object>();
        if (historical && (!"1d".equals(args.get("frequency")) || !Boolean.TRUE.equals(args.get("hasMinute")))) return update;
        var from = fields.get(historical ? "minute" : "former_minute");
        var to = fields.get(historical ? "former_minute" : "minute");
        if (from.equals(args.get("perMinute"))) update.put("perMinute", to);
        if (from.equals(args.get("fields")) && (historical || List.of("instrument", "trading_time").equals(args.get("keys")))) {
            update.put("fields", to);
            update.put("primary_key", List.of("instrument", historical ? "trading_time" : "datetime"));
        }
        return update;
    }

    private Map<String, Object> base(Map<String, Object> args) {
        var result = new LinkedHashMap<String, Object>();
        String asset = (String) args.get("asset");
        var frequencies = (List<?>) args.get("frequencies");
        var perFrequency = new LinkedHashMap<String, Object>();
        for (Object frequency : frequencies) perFrequency.put((String) frequency, fields.get(form((String) frequency, asset, false)));
        result.put("id", args.get("market") + "/" + asset + "/base");
        result.put("frequencies", frequencies);
        result.put("fields", fields.get(form("1d", asset, false)));
        result.put("frequency_fields", perFrequency);
        result.put("primary_key", List.of("instrument", "trading_date"));
        result.put("timezone", args.get("timezone"));
        result.put("source", "No real provider configured");
        result.put("license", "No real data redistribution authorized");
        result.put("synthetic", false);
        result.put("format_version", 2);
        result.put("units", Map.of("price", args.get("price"), "volume", args.get("volume"), "amount", args.get("amount"),
                "prev_close", "unadjusted source previous close; basis must be verified"));
        result.put("units_confirmed", false);
        result.put("timestamp_meaning", "source bar end; must be confirmed before production");
        result.put("trading_date_rule", "reliable explicit source trading date; never inferred from trading_time");
        result.put("rules", List.of("ohlc", "nonnegative"));
        result.put("rule_version", "market-2");
        return result;
    }
}
