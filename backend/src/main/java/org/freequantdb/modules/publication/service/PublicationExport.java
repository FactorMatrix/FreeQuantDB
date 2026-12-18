package org.freequantdb.modules.publication.service;

import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.catalog.model.CatalogManifest;

import static org.freequantdb.modules.catalog.service.CatalogPresentation.*;

import org.springframework.stereotype.Service;

import java.util.*;

/** Admission of verified receipts into a public, magnet-only catalog. */
@Service
public class PublicationExport implements ManagementDomain {
    public Set<String> operations() {
        return Set.of(
                "publication.export_candidates",
                "publication.export_scope",
                "publication.export_proof");
    }

    public Object handle(String op, Map<String, Object> a) {
        return switch (op) {
            case "publication.export_scope" -> {
                var selected = new ArrayList<String>();
                for (var s : objects(a, "indexes"))
                    if ((a.get("dataset") == null
                                    || Objects.equals(a.get("dataset"), s.get("dataset")))
                            && (a.get("frequency") == null
                                    || Objects.equals(a.get("frequency"), s.get("frequency"))))
                        selected.add((String) s.get("path"));
                yield selected;
            }
            case "publication.export_candidates" -> candidates(a);
            case "publication.export_proof" ->
                    objects(a, "entries").stream().map(PublicationExport::proof).toList();
            default -> throw new IllegalArgumentException("Unknown publication export decision");
        };
    }

    private static Object candidates(Map<String, Object> a) {
        var positions = new ArrayList<Integer>();
        var entries = objects(a, "entries");
        String wanted = (String) a.get("period");
        Integer month = a.get("month") == null ? null : Integer.parseInt(a.get("month").toString());
        for (int i = 0; i < entries.size(); i++) {
            var e = entries.get(i);
            if (wanted != null && !wanted.equals(e.get("period"))) continue;
            if (Boolean.TRUE.equals(e.get("stale"))) continue;
            if (month != null
                    && !Boolean.TRUE.equals(e.get("sparse"))
                    && !((List<?>) e.get("months")).contains(month)) continue;
            if (a.get("first") instanceof String first
                    && e.get("end") instanceof String end
                    && end.compareTo(first) < 0) continue;
            if (a.get("last") instanceof String last
                    && e.get("start") instanceof String start
                    && start.compareTo(last) > 0) continue;
            if (Boolean.FALSE.equals(e.get("identity_matches"))) continue;
            if (Boolean.TRUE.equals(e.get("sparse"))
                    && month != null
                    && e.get("start") instanceof String start
                    && e.get("end") instanceof String end
                    && (Integer.parseInt(start.substring(5, 7)) > month
                            || Integer.parseInt(end.substring(5, 7)) < month)) continue;
            if (Boolean.FALSE.equals(e.get("verified")) && !Boolean.TRUE.equals(e.get("sparse")))
                continue;
            positions.add(i);
        }
        return positions;
    }

    private static Object proof(Map<String, Object> e) {
        var raw = new LinkedHashMap<>(object(e, "raw"));
        var expected = new LinkedHashMap<>(object(e, "expected"));
        var recipe = object(e, "recipe");
        var inputs = objects(object(recipe, "rollup"), "inputs");
        var heads = object(e, "heads");
        for (var p : inputs)
            if (!Objects.equals(
                    heads.getOrDefault(p.get("period"), p.get("info_hash")), p.get("info_hash")))
                return Map.of();
        var result = new LinkedHashMap<String, Object>();
        if (!recipe.isEmpty()) {
            result.put("recipe", recipe);
            expected.put("rollup", recipe.get("rollup"));
        }
        if (!Boolean.TRUE.equals(e.get("sparse"))) raw.putIfAbsent("sha256", e.get("sha256"));
        if (expected.isEmpty() || !raw.equals(expected)) return result;
        var range = CatalogManifest.bounds(e.get("period"));
        var calendar = new HashMap<>(e);
        var actualCounts = object(expected, "daily_rows");
        var zeros =
                actualCounts.entrySet().stream()
                        .filter(p -> p.getValue() instanceof Number n && n.longValue() == 0)
                        .map(Map.Entry::getKey)
                        .toList();
        calendar.put("first", range.start().toString());
        calendar.put("last", range.end().toString());
        calendar.put("counts", actualCounts);
        calendar.put("approved_empty", zeros);
        calendar.put("through", e.get("end"));
        if (Boolean.TRUE.equals(recipe.get("sealed"))
                || Boolean.TRUE.equals(e.get("counts_sealed"))) {
            try {
                PublicationPolicy.complete(
                        calendar,
                        PublicationPolicy.list(e, "days"),
                        range.start().toString(),
                        range.end().toString());
                calendar.put("through", null);
            } catch (IllegalArgumentException missing) {
                if (Boolean.TRUE.equals(recipe.get("sealed"))) return result;
            }
        }
        try {
            expected.put("daily_rows", PublicationPolicy.counts(calendar));
        } catch (IllegalArgumentException invalid) {
            return result;
        }
        result.put("package", expected);
        return result;
    }
}
