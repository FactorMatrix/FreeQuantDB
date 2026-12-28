package org.freequantdb.modules.market.service;

import org.freequantdb.common.SdkOperation;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** Own market field sets and dataset registration. Custom registries supply exchange and unit declarations. */
@Service
public final class MarketDefinitions {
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

    @SuppressWarnings("unchecked")
    public Map<String,String> symbolPatterns(String market, String asset) {
        if (!(markets.get(market) instanceof Map<?,?> geo) || !(geo.get("assets") instanceof Map<?,?> assets)
                || !(assets.get(asset) instanceof Map<?,?> spec)) return Map.of();
        var overrides = (Map<String,String>) spec.get("exchange_patterns");
        var patterns = new LinkedHashMap<String,String>();
        for (var venue : (List<String>)spec.get("exchanges"))
            patterns.put(venue,overrides.getOrDefault(venue,(String)spec.get("symbol_pattern")));
        return patterns;
    }

    public record MarketTuple(String market, String asset, String dataType, String frequency) {}

    /**
     * Match a catalog scope strictly against built-in registered market contracts.
     * Returns {@code null} for all arbitrary or third-party dataset paths.
     */
    public MarketTuple legacyMarketTuple(String scope) {
        if (scope == null) return null;
        var parts = scope.split("/", -1);
        if (parts.length != 4) return null;
        if (!(markets.get(parts[0]) instanceof Map<?, ?> market)
                || !(market.get("assets") instanceof Map<?, ?> assets)
                || !(assets.get(parts[1]) instanceof Map<?, ?> spec)) return null;
        if (!((List<?>) spec.get("data_types")).contains(parts[2])
                || !((List<?>) spec.get("frequencies")).contains(parts[3])) return null;
        return new MarketTuple(parts[0], parts[1], parts[2], parts[3]);
    }

    public boolean usesMinuteIndex(Map<String, Object> index) {
        if ("event".equals(index.get("kind"))) return false;
        String scope = index.get("scope") instanceof String s ? s : null;
        Object declaredFreq = index.get("frequency");
        MarketTuple tuple = legacyMarketTuple(scope);
        String freq = declaredFreq instanceof String f && !f.isEmpty() ? f : (tuple == null ? null : tuple.frequency());
        if (!"1m".equals(freq) || tuple == null) return false;
        var variants = contractVariants("1m", tuple.asset());
        return variants.stream().anyMatch(shape -> List.copyOf(shape.keySet()).equals(index.get("fields")))
                && "instrument".equals(index.get("instrument_column")) && "datetime".equals(index.get("time_column"));
    }

    @SuppressWarnings("unchecked")
    public Map<String, String> columns(String frequency, String asset, boolean limits) {
        return (Map<String, String>) fields.get(form(frequency, asset, limits));
    }

    public Map<String,Object> fieldsFor(Map<String,Object> schema,String dataset,String frequency) {
        var current = AuditCoverage.map(schema.get("fields"));
        var selected = new java.util.HashMap<String,Object>();
        selected.put("active",schema.get("active_frequency"));
        selected.put("frequencies",schema.get("frequencies"));
        selected.put("requested",frequency);
        var fields = frequency.equals(schemaFrequency(selected)) ? current
                : AuditCoverage.map(AuditCoverage.map(schema.get("frequency_fields")).get(frequency));
        if (fields.isEmpty()) fields = new java.util.LinkedHashMap<>(columns(frequency,dataset.split("/")[1],false));
        return fields;
    }

    public Map<String,Object> qualityRequest(Path path,Map<String,Object> entry,Map<String,Object> schema,List<String> plugins,Map<String,Object> contract) {
        String dataset = (String)entry.get("dataset"), frequency = (String)entry.get("frequency");
        String first = (String)entry.get("start_date"), last = (String)entry.get("end_date");
        boolean sparse=Integer.valueOf(2).equals(entry.get("schema_version"));
        var fields = fieldsFor(schema,dataset,frequency);
        var spec = qualitySpec(dataset,frequency,first,last,sparse,schema,plugins,contract);
        var request = new java.util.LinkedHashMap<String,Object>();
        request.put("path",path.toString()); request.put("frequency",frequency); request.put("timezone",schema.get("timezone"));
        request.put("fields",fields); request.put("sparse",sparse); request.put("rows",entry.get("rows"));
        request.put("first",first); request.put("last",last); request.put("days",entry.get("trading_days"));
        request.put("groups",entry.get("day_groups")); request.put("spec",spec);
        return request;
    }

    public Map<String,Object> qualitySpec(String dataset,String frequency,String first,String last,boolean sparse,
            Map<String,Object> schema,List<String> plugins,Map<String,Object> contract) {
        var parts = dataset.split("/");
        var geo = AuditCoverage.map(markets.get(parts[0]));
        var asset = AuditCoverage.map(AuditCoverage.map(geo.get("assets")).get(parts[1]));
        var patterns = new java.util.HashMap<String,Object>();
        for(String venue : AuditCoverage.strings(asset.get("exchanges")))
            patterns.put(venue,AuditCoverage.map(asset.get("exchange_patterns")).getOrDefault(venue,asset.get("symbol_pattern")));
        var windows = new java.util.LinkedHashMap<String,Object>();
        if ("1m".equals(frequency)) AuditCoverage.map(schema.get("sessions")).forEach((date, spans) -> {
            if (date.compareTo(first) >= 0 && date.compareTo(last) <= 0) windows.put(date,AuditCoverage.list(spans).stream()
                    .map(AuditCoverage::map).map(span -> Map.of("start",span.get("start").toString().replace(' ','T'),
                            "end",span.get("end").toString().replace(' ','T'))).toList());
        });
        boolean confirmed = Boolean.TRUE.equals(schema.get("units_confirmed"));
        var spec = new java.util.LinkedHashMap<String,Object>();
        spec.put("asset",parts[1]); spec.put("nullable",asset.getOrDefault("nullable_fields",List.of()));
        spec.put("checkUnits",!sparse || confirmed); spec.put("confirmed",confirmed); spec.put("units",schema.get("units"));
        spec.put("volumeUnits",asset.get("volume_units")); spec.put("priceUnits",asset.get("price_units"));
        var amounts = AuditCoverage.list(asset.get("amount_units"));
        spec.put("amountUnits",amounts.isEmpty()?geo.get("amount_units"):amounts);
        spec.put("positiveFields",asset.getOrDefault("positive_fields",List.of()));
        spec.put("calendar",AuditCoverage.map(schema.get("calendars")).getOrDefault(frequency,List.of())); spec.put("sessions",windows);
        spec.put("symbolPatterns",patterns); spec.putAll(contract); spec.put("rules",schema.getOrDefault("rules",List.of())); spec.put("plugins",plugins);
        return spec;
    }

    public boolean supportsLimits(String asset) { return limitAssets.contains(asset); }

    public boolean hasMinuteExtensions(String asset) { return minuteExtensions.containsKey(asset); }

    private String form(String frequency, String asset, boolean limits) {
        if ("1m".equals(frequency)) return "minute";
        if (!"1d".equals(frequency)) throw new IllegalArgumentException("Market format supports 1d or 1m");
        if ("future".equals(asset)) return "futures";
        return limits && supportsLimits(asset) ? "limits" : "daily";
    }

    @SdkOperation("query.contract")
    public Object queryContract(Map<String, Object> args) {
        return form((String) args.get("frequency"), (String) args.get("asset"), Boolean.TRUE.equals(args.get("limits")));
    }

    @SdkOperation("query.contractVariants")
    public Object queryContractvariants(Map<String, Object> args) {
        return contractVariants((String) args.get("frequency"), (String) args.get("asset"));
    }

    @SdkOperation("schema.parts")
    public Object schemaParts(Map<String, Object> args) {
        if (!(args.get("id") instanceof String id) || !DATASET.matcher(id).matches())
            throw new IllegalArgumentException("Dataset id must be market/asset/data_type");
        return List.of(id.split("/"));
    }

    @SdkOperation("schema.base")
    public Object schemaBase(Map<String, Object> args) {
        return base(args);
    }

    @SdkOperation("schema.version")
    public Object schemaVersion(Map<String, Object> args) {
        if (!(args.get("version") instanceof Number v) || v.doubleValue() != 2) throw new IllegalArgumentException("Unsupported market format version");
        if (!(args.get("frequencies") instanceof List<?> items) || items.isEmpty() ||
                items.stream().anyMatch(item -> !(item instanceof String s) || !FREQUENCY.matcher(s).matches()))
            throw new IllegalArgumentException("Invalid frequency");
        return true;
    }

    @SdkOperation("schema.frequency")
    public Object schemaFrequency(Map<String, Object> args) {
        String active = (String) args.get("active");
        String frequency;
        if (active != null && !active.isEmpty()) {
            frequency = active;
        } else if (args.get("frequencies") instanceof List<?> list && !list.isEmpty() && list.get(0) instanceof String first) {
            frequency = first;
        } else if (args.get("requested") instanceof String req && !req.isEmpty()) {
            frequency = req;
        } else {
            throw new IllegalArgumentException("Dataset schema must declare active_frequency or frequencies");
        }
        if (args.containsKey("requested") && args.get("requested") != null
                && !((List<?>) args.get("frequencies")).contains(args.get("requested")))
            throw new IllegalArgumentException("Frequency not declared in dataset: " + args.get("requested"));
        return frequency;
    }

    public Object schemaMinuteView(Map<String, Object> args) {
        return minuteView(args);
    }

    /** Default schemas may add frequencies without changing the existing default or order. */
    public boolean schemaRefresh(Set<String> changes, List<?> previous, List<?> proposed) {
        if (!changes.contains("frequencies"))
            return Set.of("fields", "frequency_fields").containsAll(changes);
        return !previous.isEmpty() && proposed.size() > previous.size()
                && proposed.subList(0, previous.size()).equals(previous)
                && Set.of("fields", "frequency_fields", "frequencies").containsAll(changes);
    }

    @SdkOperation("file_quality.request")
    public Object request(Map<String, Object> args) {
        return qualityRequest(Path.of((String)args.get("path")),AuditCoverage.map(args.get("entry")),
                            AuditCoverage.map(args.get("schema")),AuditCoverage.strings(args.get("plugins")),AuditCoverage.map(args.get("contract")));
    }

    @SuppressWarnings("unchecked")
    public List<Map<String,String>> contractVariants(String frequency, String asset) {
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

    public List<Map<String,Object>> defaults() {
        var schemas = new java.util.ArrayList<Map<String,Object>>();
        markets.forEach((market, value) -> {
            var assets = (Map<?,?>) ((Map<?,?>) value).get("assets");
            for (var asset : assets.keySet()) {
                var body = defaultBody(market + "/" + asset + "/base");
                if (body != null) {
                    for (var key : List.of("instruments", "sessions", "calendars")) body.putIfAbsent(key, Map.of());
                }
                if (body != null) schemas.add(body);
            }
        });
        return schemas;
    }

    public Map<String,Object> defaultBody(String dataset) {
        var parts = dataset.split("/");
        if (parts.length != 3 || !(markets.get(parts[0]) instanceof Map<?,?> market)
                || !(market.get("assets") instanceof Map<?,?> assets)
                || !(assets.get(parts[1]) instanceof Map<?,?> spec)
                || !((List<?>)spec.get("data_types")).contains(parts[2])) return null;
        var amount = (List<?>)spec.get("amount_units");
        if (amount.isEmpty()) amount = (List<?>)market.get("amount_units");
        return base(Map.of("market",parts[0], "asset",parts[1], "frequencies",spec.get("frequencies"),
                "timezone",market.get("timezone"), "volume",((List<?>)spec.get("volume_units")).get(0),
                "price",((List<?>)spec.get("price_units")).get(0), "amount",amount.get(0)));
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
