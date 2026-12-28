package org.freequantdb.modules.query.vo;

import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.query.model.MarketContract;
import org.freequantdb.modules.market.service.MarketDefinitions;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

/** Canonical registry view for the selected frequency and hashes carried by immutable market packages. */
@Service
@SuppressWarnings("unchecked")
public class MarketRegistryView {
    private final DatasetRegistryApi registry;
    private final MarketDefinitions definitions;
    private final ObjectMapper json;

    public MarketRegistryView(DatasetRegistryApi registry, MarketDefinitions definitions, ObjectMapper json) {
        this.registry = registry;
        this.definitions = definitions;
        this.json = json;
    }

    @SdkOperation("schema.contract_hash")
    public Object contractHash(Map<String,Object> args) {
        return hash((Map<String,Object>)args.get("body"));
    }

    @SdkOperation("schema.readable_hashes")
    public Object schemaReadableHashes(Map<String,Object> args) {
        return readableHashes((Map<String,Object>)args.get("body"), (String)args.get("frequency"));
    }

    public record Contract(String dataset, String frequency, Map<String,Object> body, Map<String,String> fields, Map<String,String> patterns) {
        public String timezone() { return (String)body.get("timezone"); }
    }

    public Contract resolve(Path database, Map<String,Object> index) {
        return resolve(database,index,Map.of());
    }

    public Contract resolve(Path database, Map<String,Object> index, Map<String,Map<String,String>> patternOverrides) {
        if ("event".equals(index.get("kind"))) return null;
        String scope = index.get("scope") instanceof String s ? s : null;
        String dataset = index.get("dataset") instanceof String d && !d.isEmpty() ? d : null;
        String frequency = index.get("frequency") instanceof String f && !f.isEmpty() ? f : null;
        if (dataset == null || frequency == null) {
            var tuple = definitions.legacyMarketTuple(scope);
            if (tuple == null) return null;
            dataset = tuple.market() + "/" + tuple.asset() + "/" + tuple.dataType();
            frequency = tuple.frequency();
        }
        var body = registry.dataset(database.toString(), dataset);
        if (body == null || !((List<?>)body.get("frequencies")).contains(frequency)) return null;
        String market = dataset.substring(0, dataset.lastIndexOf('/'));
        if (!patternOverrides.containsKey(market)) {
            var local = registry.patterns(database.toString(), dataset);
            if (local != null) patternOverrides = Map.of(market, local);
        }
        return contract(body, frequency, index, patternOverrides, false);
    }

    public Contract forSdk(Map<String,Object> body, String frequency, Map<String,Object> index, Map<String,Map<String,String>> overrides) {
        return contract(body, frequency, index, overrides, true);
    }

    private Contract contract(Map<String,Object> body, String frequency, Map<String,Object> index,
                              Map<String,Map<String,String>> patternOverrides, boolean sdk) {
        String[] parts = ((String)body.get("id")).split("/");
        String asset = parts[1];
        var primary = (Map<String,String>)body.get("fields");
        var freqs = (List<?>)body.getOrDefault("frequencies", List.of());
        String current = (String)body.get("active_frequency");
        if (current == null || current.isEmpty()) current = freqs.isEmpty() ? frequency : String.valueOf(freqs.get(0));
        var perFrequency = (Map<String,Map<String,String>>)body.getOrDefault("frequency_fields", Map.of());
        var fields = frequency.equals(current) ? primary : perFrequency.getOrDefault(frequency, definitions.columns(frequency, asset, false));
        var variants = definitions.contractVariants(frequency, asset);
        // JSON object order in the persisted schema is immaterial; contract order is canonical.
        var currentFields = fields;
        var canonical = variants.stream().filter(currentFields::equals).findFirst().orElseThrow(
                () -> new IllegalArgumentException("Invalid frequency-specific market contract: " + frequency));
        var expected = List.of("instrument", "1d".equals(frequency) ? "trading_date" : "datetime");
        var published = index == null ? List.copyOf(canonical.keySet()) : (List<String>)index.get("fields");
        var keys = index == null ? expected : List.of((String)index.get("instrument_column"), (String)index.get("time_column"));
        String shape = MarketContract.catalogShape(new MarketContract.Catalog(index == null ? null : (String)index.get("kind"),
                frequency, true, sdk, keys, expected, published, List.copyOf(canonical.keySet()),
                variants.stream().map(v -> List.copyOf(v.keySet())).toList()));
        if (shape.equals("descriptor") && !sdk) return null;
        if (shape.equals("variant")) {
            canonical = variants.stream().filter(v -> List.copyOf(v.keySet()).equals(published)).findFirst().orElseThrow();
            body = new LinkedHashMap<>(body);
            var per = new LinkedHashMap<>(perFrequency);
            per.put(frequency, canonical);
            body.put("frequency_fields", per);
            if (frequency.equals(current)) body.put("fields",canonical);
        }
        return new Contract((String) body.get("id"), frequency, body, canonical,
                patternOverrides.getOrDefault(parts[0]+"/"+asset,definitions.symbolPatterns(parts[0], asset)));
    }

    public Set<String> readableHashes(Map<String,Object> body, String frequency) {
        var hashes = new LinkedHashSet<String>();
        hashes.add(hash(body));
        var frequencies = (List<String>)body.get("frequencies");
        if (!"1d".equals(frequency) || !frequencies.contains("1m")) return hashes;
        var per = (Map<String,Object>)body.getOrDefault("frequency_fields", Map.of());
        var args = new HashMap<String,Object>();
        args.put("frequency",frequency); args.put("action","hash"); args.put("hasMinute",true);
        args.put("perMinute",per.get("1m")); args.put("fields",body.get("fields")); args.put("keys",body.get("primary_key"));
        var changes = (Map<String,Object>)definitions.schemaMinuteView(args);
        if (!changes.isEmpty()) {
            var historical = new LinkedHashMap<>(body);
            if (changes.containsKey("perMinute")) {
                var old = new LinkedHashMap<>(per);
                old.put("1m",changes.get("perMinute"));
                historical.put("frequency_fields",old);
            }
            if (changes.containsKey("fields")) {
                historical.put("fields",changes.get("fields")); historical.put("primary_key",changes.get("primary_key"));
            }
            hashes.add(hash(historical));
        }
        if ("index".equals(body.get("id").toString().split("/")[1])) {
            var old = new LinkedHashMap<>(body);
            old.put("frequencies",frequencies.stream().filter(f -> !f.equals("1m")).toList());
            var beforeMinutes = new LinkedHashMap<>(per);
            beforeMinutes.remove("1m"); old.put("frequency_fields",beforeMinutes);
            hashes.add(hash(old));
        }
        return hashes;
    }

    public String hash(Map<String,Object> body) {
        var signed = new LinkedHashMap<>(body);
        for (String key : List.of("calendars","instruments","sessions")) signed.remove(key);
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(
                    literal(signed).getBytes(StandardCharsets.US_ASCII)));
        } catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
    }

    // The original wire signature uses json.dumps(..., sort_keys=True), including spaces and ASCII escapes.
    private String literal(Object value) {
        if (value instanceof Map<?,?> map) {
            var text = new StringJoiner(", ", "{", "}");
            var keys = map.keySet().stream().map(String.class::cast).sorted(MarketRegistryView::compareCodePoints).toList();
            for (String key : keys) text.add(literal(key) + ": " + literal(map.get(key)));
            return text.toString();
        }
        if (value instanceof Collection<?> list) {
            var text = new StringJoiner(", ", "[", "]");
            list.forEach(v -> text.add(literal(v))); return text.toString();
        }
        if (value instanceof Double || value instanceof Float) {
            double floating = ((Number)value).doubleValue();
            if (floating == 0) return Double.doubleToRawLongBits(floating) < 0 ? "-0.0" : "0.0";
            if (!Double.isFinite(floating)) throw new IllegalArgumentException("Invalid floating point registry value");
            var decimal = new java.math.BigDecimal(com.fasterxml.jackson.core.io.schubfach.DoubleToDecimal.toString(floating))
                    .stripTrailingZeros();
            // Schubfach's Java wire format requires at least two significant digits for tiny subnormals.
            // Older signatures use the shortest round-tripping decimal, including one-digit subnormals.
            if (Math.abs(floating) < Double.MIN_NORMAL && decimal.precision() > 1) {
                var oneDigit = new java.math.BigDecimal(floating).round(
                        new java.math.MathContext(1,java.math.RoundingMode.HALF_EVEN));
                if (oneDigit.doubleValue() == floating) decimal = oneDigit.stripTrailingZeros();
            }
            int exponent = decimal.precision() - decimal.scale() - 1;
            if (exponent < -4 || exponent >= 16) return decimal.movePointLeft(exponent).toPlainString()
                    + String.format(Locale.ROOT,"e%+03d",exponent);
            return decimal.toPlainString() + (decimal.scale() <= 0 ? ".0" : "");
        }
        try {
            String quoted = json.writeValueAsString(value);
            var out = new StringBuilder();
            // Jackson uses uppercase hexadecimal for control characters. Normalize only actual escape sequences.
            for (int i = 0; i < quoted.length(); i++) {
                char c = quoted.charAt(i);
                if (c == '\\' && i+1 < quoted.length()) {
                    char escape = quoted.charAt(++i);
                    out.append(c).append(escape);
                    if (escape == 'u') {
                        out.append(quoted.substring(i+1,i+5).toLowerCase(Locale.ROOT)); i += 4;
                    }
                } else if (c >= 0x7f) out.append(String.format(Locale.ROOT,"\\u%04x",(int)c));
                else out.append(c);
            }
            return out.toString();
        } catch (IOException error) { throw new IllegalArgumentException("Invalid market registry JSON",error); }
    }
    private static int compareCodePoints(String a, String b) {
        int i = 0, j = 0;
        while (i<a.length() && j<b.length()) {
            int x = a.codePointAt(i), y = b.codePointAt(j);
            if (x != y) return Integer.compare(x,y);
            i += Character.charCount(x); j += Character.charCount(y);
        }
        return Integer.compare(a.length()-i, b.length()-j);
    }
}
