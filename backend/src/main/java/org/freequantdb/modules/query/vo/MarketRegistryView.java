package org.freequantdb.modules.query.vo;

import org.freequantdb.common.ContractHash;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.query.model.MarketContract;
import org.freequantdb.modules.market.service.MarketDefinitions;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.nio.file.Path;
import java.util.*;

/**
 * Single authoritative contract resolver for registered per-scope financial market datasets.
 * Generic datasets without an explicit {@code market_contract} never enter financial market logic,
 * regardless of whether their scope happens to end in {@code 1d} or {@code 1m}.
 */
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

    public record Contract(
            String scope,
            String dataset,
            String asset,
            String bar,
            Map<String,Object> body,
            Map<String,String> fields,
            Map<String,String> patterns,
            Set<String> calendar) {
        public String timezone() { return (String)body.get("timezone"); }
        public String frequency() { return bar; }
    }

    public Contract resolve(Path database, Map<String,Object> index) {
        return resolve(database, index, Map.of());
    }

    public Contract resolve(Path database, Map<String,Object> index, Map<String,Map<String,String>> patternOverrides) {
        if (index == null || "event".equals(index.get("kind"))) return null;
        String scope = CatalogManifest.scopeOf(index);
        if (scope == null || scope.isBlank()) return null;
        return resolveScope(database, scope, index, patternOverrides, false);
    }

    /** Resolve an explicit financial market contract strictly by canonical {@code scope}. */
    public Contract resolveScope(Path database, String scope, Map<String,Object> index) {
        return resolveScope(database, scope, index, Map.of(), false);
    }

    public Contract resolveScope(Path database, String scope, Map<String,Object> index,
                                 Map<String,Map<String,String>> patternOverrides, boolean sdk) {
        if (scope == null || scope.isBlank()) return null;
        if (index != null && "event".equals(index.get("kind"))) return null;
        String db = database.toString();
        Map<String, Object> body = registry.dataset(db, scope);
        if (body == null) return null;
        return fromBody(db, scope, body, index, patternOverrides, sdk);
    }

    public Contract fromBody(String db, String scope, Map<String,Object> body, Map<String,Object> index,
                             Map<String,Map<String,String>> patternOverrides, boolean sdk) {
        if (body == null || !(body.get("market_contract") instanceof Map<?, ?> mc)) return null;
        String market = String.valueOf(mc.get("market"));
        String asset = String.valueOf(mc.get("asset"));
        String bar = String.valueOf(mc.get("bar"));
        String marketKey = market + "/" + asset;
        var overrides = patternOverrides == null ? Map.<String, Map<String, String>>of() : patternOverrides;
        if (!overrides.containsKey(marketKey) && db != null) {
            var local = registry.patterns(db, scope);
            if (local != null) overrides = Map.of(marketKey, local);
        }
        return contract(scope, market, asset, bar, body, index, overrides, sdk);
    }

    private Contract contract(String scope, String market, String asset, String bar,
                              Map<String,Object> body, Map<String,Object> index,
                              Map<String,Map<String,String>> patternOverrides, boolean sdk) {
        var declared = (Map<String,String>) body.get("fields");
        var fields = declared != null && !declared.isEmpty() ? declared : definitions.columns(bar, asset, false);
        var variants = definitions.contractVariants(bar, asset);
        var currentFields = fields;
        var canonical = variants.stream().filter(currentFields::equals).findFirst().orElseThrow(
                () -> new IllegalArgumentException("Invalid market contract variant for " + scope + ": " + bar));
        var expected = List.of("instrument", "1d".equals(bar) ? "trading_date" : "datetime");
        var published = index == null ? List.copyOf(canonical.keySet()) : (List<String>) index.get("fields");
        var keys = index == null ? expected : List.of((String) index.get("instrument_column"), (String) index.get("time_column"));
        String shape = MarketContract.catalogShape(new MarketContract.Catalog(
                index == null ? null : (String) index.get("kind"),
                bar, true, sdk, keys, expected, published, List.copyOf(canonical.keySet()),
                variants.stream().map(v -> List.copyOf(v.keySet())).toList()));
        if (shape.equals("descriptor") && !sdk) return null;
        if (shape.equals("variant")) {
            canonical = variants.stream().filter(v -> List.copyOf(v.keySet()).equals(published)).findFirst().orElseThrow();
            body = new LinkedHashMap<>(body);
            body.put("fields", canonical);
        }
        var calendarList = body.get("calendar") instanceof List<?> c
                ? c.stream().map(String::valueOf).toList() : List.<String>of();
        return new Contract(
                scope,
                market + "/" + asset + "/base",
                asset,
                bar,
                body,
                canonical,
                patternOverrides.getOrDefault(market + "/" + asset, definitions.symbolPatterns(market, asset)),
                new TreeSet<>(calendarList));
    }

    public Set<String> readableHashes(Map<String,Object> body, String bar) {
        var hashes = new LinkedHashSet<String>();
        hashes.add(hash(body));
        if (body.get("legacy_schema_hashes") instanceof Collection<?> legacy) {
            for (Object item : legacy) {
                if (item instanceof String s && !s.isBlank()) hashes.add(s);
            }
        }
        if (body.get("frequencies") instanceof List<?>) {
            hashes.addAll(definitions.legacyReadableHashes(body, bar));
        }
        return hashes;
    }

    public String hash(Map<String,Object> body) {
        return ContractHash.hash(json, body);
    }
}
