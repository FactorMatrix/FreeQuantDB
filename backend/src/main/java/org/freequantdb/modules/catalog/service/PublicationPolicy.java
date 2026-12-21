package org.freequantdb.modules.catalog.service;

import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.CatalogManifest;

import static org.freequantdb.modules.catalog.model.CatalogManifest.require;

import org.springframework.stereotype.Service;

import java.time.*;
import java.util.*;

/** Calendar evidence and admission of a daily, monthly or annual publication. */
@Service
public class PublicationPolicy {

    @SuppressWarnings("unchecked")
    public static <T> List<T> list(Map<String, Object> data, String key) {
        return data.get(key) instanceof List<?> v ? (List<T>) v : List.of();
    }

    private static Map<String, Object> obj(Map<String, Object> data, String key) {
        return CatalogPresentation.object(data, key);
    }

    private static String text(Map<String, Object> data, String key) {
        return (String) data.get(key);
    }

    public Object publicationCheck(Map<String, Object> a) {
        check(list(a, "days"), obj(a, "index"));
        return true;
    }

    public Object publicationConfirm(Map<String, Object> a) {
        return confirm(a);
    }

    public Object publicationCounts(Map<String, Object> a) {
        return counts(a);
    }

    @SdkOperation("publication.partitions")
    public Object publicationPartitions(Map<String, Object> a) {
        return partitions(a);
    }

    public Object publicationVisible(Map<String, Object> a) {
        return visible(a);
    }

    public Object publicationSources(Map<String, Object> a) {
        return sources(a);
    }

    public Object publicationBounds(Map<String, Object> a) {
        var options = new HashMap<>(a);
        Object month = options.get("month");
        if (month != null) {
            int number;
            try {
                number = Integer.parseInt(month.toString());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("month must be between 1 and 12");
            }
            require(number >= 1 && number <= 12, "month must be between 1 and 12");
            if (options.get("year") == null) options.remove("month");
        }
        return org.freequantdb.modules.catalog.service.ScopeBounds.resolve(options);
    }

    public Object publicationReceipt(Map<String, Object> a) {
        return receipt(a);
    }

    public Object publicationRevision(Map<String, Object> a) {
        if (Boolean.FALSE.equals(a.get("matching_sources")))
            throw new IllegalArgumentException(
                    "A rollup input was published or revised during aggregation");
        if (Boolean.FALSE.equals(a.get("matching_digests")))
            throw new IllegalArgumentException(
                    "Rollup source digest differs from the trusted trading-day index");
        boolean same =
                Boolean.TRUE.equals(a.get("same_bytes"))
                        && Boolean.TRUE.equals(a.get("same_day_index"));
        long version =
                Math.max(
                        CatalogPresentation.number(a, "requested"),
                        CatalogPresentation.number(a, "current") + 1);
        return Map.of("reuse", same, "version", version);
    }

    public Object publicationBegin(Map<String, Object> a) {
        boolean aggregate = Boolean.TRUE.equals(a.get("aggregate"));
        Object kind = a.get("kind");
        boolean daily = "day".equals(kind);
        boolean archive = "month".equals(kind) || "year".equals(kind);
        require(
                a.get("complete") instanceof Boolean && (archive || !aggregate && daily),
                aggregate
                        ? "Aggregation requires month or year granularity and a boolean"
                              + " completion flag"
                        : "Invalid publication granularity/completion flag");
        require(
                !archive || aggregate || Boolean.TRUE.equals(a.get("has_period")),
                "Month/year publication requires an explicit YYYYMM/ YYYY period");
        return Map.of(
                "daily",
                daily,
                "sources",
                "year".equals(kind) ? List.of("day", "month") : List.of("day"));
    }

    public Object publicationActivate(Map<String, Object> a) {
        if (!Boolean.TRUE.equals(a.get("known")) || Boolean.TRUE.equals(a.get("sparse")))
            return "register";
        require(
                Boolean.TRUE.equals(a.get("days_match")),
                "Existing content identity has a conflicting trading-day index");
        return Boolean.TRUE.equals(a.get("active")) ? "publish" : "retain";
    }

    public Object publicationAdopt(Map<String, Object> a) {
        require(
                !Boolean.FALSE.equals(a.get("rollup_identity")),
                "Existing torrent identity differs from the reproducible rollup profile");
        require(
                !Boolean.FALSE.equals(a.get("metadata_identity")),
                "Known market content has a conflicting torrent identity");
        return Boolean.TRUE.equals(a.get("current"))
                        && Boolean.TRUE.equals(a.get("present"))
                        && Boolean.TRUE.equals(a.get("proven_bytes"))
                ? "publish"
                : "stage";
    }

    public Object publicationDocuments(Map<String, Object> a) {
        var indexes = obj(a, "indexes");
        var selected = new TreeSet<String>();
        for (var path : indexes.keySet()) {
            var idx = obj(indexes, path);
            if (!obj(idx, "period_states").isEmpty()
                    || !obj(idx, "provided_range").isEmpty()) selected.add(path);
        }
        selected.addAll(PublicationPolicy.<String>list(a, "referenced"));
        require(
                !selected.isEmpty(),
                "No verified local publications match the requested catalog scope");
        return selected;
    }

    private static void check(Collection<String> days, Map<String, Object> index) {
        var states = obj(index, "period_states");
        var bounds = obj(index, "provided_range");
        require(
                days.stream().noneMatch(day -> CatalogManifest.declaredEmpty(states, day)),
                "Included records conflict with a declared date state");
        if (!bounds.isEmpty())
            require(
                    days.stream()
                            .allMatch(
                                    d ->
                                            d.compareTo(text(bounds, "start_date")) >= 0
                                                    && d.compareTo(text(bounds, "end_date")) <= 0),
                    "Included records fall outside the declared provided_range");
    }

    private static Set<String> dates(String from, String to, Map<String, Object> index) {
        var b = obj(index, "provided_range");
        LocalDate first = LocalDate.parse(from), last = LocalDate.parse(to);
        if (!b.isEmpty()) {
            var lower = LocalDate.parse(text(b, "start_date"));
            var upper = LocalDate.parse(text(b, "end_date"));
            if (lower.isAfter(first)) first = lower;
            if (upper.isBefore(last)) last = upper;
        }
        var result = new TreeSet<String>();
        for (var d = first; !d.isAfter(last); d = d.plusDays(1)) result.add(d.toString());
        return result;
    }

    private static Set<String> empty(Map<String, Object> a, Set<String> dates, String through) {
        var result = new HashSet<String>();
        var states = obj(obj(a, "index"), "period_states");
        var calendar = new TreeSet<>(PublicationPolicy.<String>list(a, "calendar"));
        for (var d : dates) {
            if (CatalogManifest.declaredEmpty(states, d)
                    || (!calendar.isEmpty()
                            && d.compareTo(calendar.first()) >= 0
                            && d.compareTo(calendar.last()) <= 0
                            && (through == null || d.compareTo(through) <= 0)
                            && !calendar.contains(d))) result.add(d);
        }
        return result;
    }

    public static void complete(Map<String, Object> a, List<String> days, String first, String last) {
        check(days, obj(a, "index"));
        var covered = dates(first, last, obj(a, "index"));
        var emptyDays = empty(a, covered, null);
        covered.removeAll(days);
        covered.removeAll(emptyDays);
        covered.removeAll(list(a, "approved_empty"));
        var today = LocalDate.now(ZoneId.of(text(a, "timezone")));
        require(
                covered.isEmpty() && LocalDate.parse(last).isBefore(today),
                "An unfinished or missing-day period cannot be declared complete");
    }

    private static Object confirm(Map<String, Object> a) {
        var range = CatalogManifest.bounds(a.get("period"));
        require(range.kind().equals(a.get("kind")), "Invalid market package period");
        var days = PublicationPolicy.<String>list(a, "days");
        String first = range.start().toString(), last = range.end().toString();
        require(
                !days.isEmpty()
                        && first.compareTo(days.get(0)) <= 0
                        && days.get(days.size() - 1).compareTo(last) <= 0,
                "Input rows fall outside the requested package period");
        String asOf = text(a, "as_of");
        if (asOf == null) asOf = days.get(days.size() - 1);
        require(
                days.get(days.size() - 1).compareTo(asOf) <= 0 && asOf.compareTo(last) <= 0,
                "as_of must cover all included trading days within the package period");
        if (!Boolean.TRUE.equals(a.get("complete"))) {
            check(days, obj(a, "index"));
            return asOf;
        }
        complete(a, days, first, last);
        var instruments = obj(a, "instruments");
        var counts = obj(a, "counts");
        for (var d : days) {
            var records = obj(instruments, d);
            var actual = obj(counts, d);
            require(
                    !records.isEmpty(),
                    "Complete period requires authoritative instrument/record coverage");
            require(
                    records.keySet().containsAll(actual.keySet()),
                    "Complete period has instruments without coverage metadata: " + d);
            for (var symbol : records.keySet()) {
                var expect = obj(records, symbol);
                String status = text(expect, "status");
                long amount = CatalogPresentation.number(actual, symbol);
                if ("suspended".equals(status)
                        || "not_listed".equals(status)
                        || "expired".equals(status))
                    require(
                            amount == 0,
                            "Records conflict with legal absence metadata: " + d + ", " + symbol);
                else {
                    require(
                            "trading".equals(status) && expect.get("expected_rows") != null,
                            "Complete period requires confirmed expected rows: "
                                    + d
                                    + ", "
                                    + symbol);
                    require(
                            amount == CatalogPresentation.number(expect, "expected_rows"),
                            "Incomplete record coverage: "
                                    + d
                                    + ", "
                                    + symbol
                                    + ", actual="
                                    + amount
                                    + ", expected="
                                    + expect.get("expected_rows"));
                }
            }
        }
        return asOf;
    }

    public static Object counts(Map<String, Object> a) {
        var values = new TreeMap<String, Object>();
        obj(a, "counts")
                .forEach(
                        (d, n) -> {
                            if (((Number) n).longValue() > 0) values.put(d, n);
                        });
        check(values.keySet(), obj(a, "index"));
        var covered = dates(text(a, "first"), text(a, "last"), obj(a, "index"));
        require(
                covered.containsAll(values.keySet()),
                "Published rows conflict with the declared date coverage");
        var zeros = empty(a, covered, text(a, "through"));
        for (String d : PublicationPolicy.<String>list(a, "approved_empty"))
            if (covered.contains(d)) zeros.add(d);
        zeros.forEach(d -> values.putIfAbsent(d, 0));
        return values;
    }

    private static Object receipt(Map<String, Object> a) {
        var days = PublicationPolicy.<String>list(a, "days");
        check(days, obj(a, "index"));
        boolean sealed = Boolean.TRUE.equals(a.get("requested"));
        if (sealed || Boolean.TRUE.equals(a.get("previous"))) {
            try {
                complete(a, days, text(a, "first"), text(a, "last"));
                sealed = true;
            } catch (IllegalArgumentException e) {
                if (sealed) throw e;
            }
        }
        var facts = new HashMap<>(a);
        facts.put("through", sealed ? null : a.get("end"));
        return Map.of("daily_rows", counts(facts), "sealed", sealed);
    }

    private static Object partitions(Map<String, Object> a) {
        String asked = text(a, "granularity"), cut = text(a, "as_of");
        require(
                asked != null && Set.of("calendar", "year", "month", "day").contains(asked),
                "Unsupported production granularity");
        require(
                !"calendar".equals(asked) || cut != null,
                "Calendar production requires an explicit as_of date");
        var days = new TreeSet<>(PublicationPolicy.<String>list(a, "days"));
        require(days.size() == list(a, "days").size(), "Duplicate declared trading days");
        require(
                cut == null || days.isEmpty() || days.last().compareTo(cut) <= 0,
                "Source trading day is after the production as_of date");
        var groups = new LinkedHashMap<String, List<String>>();
        var kinds = new HashMap<String, String>();
        for (String day : days) {
            String kind = asked;
            if ("calendar".equals(kind)) {
                if (day.substring(0, 4).compareTo(cut.substring(0, 4)) < 0) kind = "year";
                else if (day.substring(0, 7).compareTo(cut.substring(0, 7)) < 0) kind = "month";
                else kind = "day";
            }
            var p =
                    day.replace("-", "")
                            .substring(
                                    0,
                                    switch (kind) {
                                        case "year" -> 4;
                                        case "month" -> 6;
                                        default -> 8;
                                    });
            groups.computeIfAbsent(p, k -> new ArrayList<>()).add(day);
            kinds.put(p, kind);
        }
        return groups.entrySet().stream()
                .map(
                        g ->
                                Map.of(
                                        "granularity",
                                        kinds.get(g.getKey()),
                                        "period",
                                        g.getKey(),
                                        "trading_days",
                                        g.getValue()))
                .toList();
    }

    private static Object visible(Map<String, Object> a) {
        var entries = new ArrayList<>(CatalogPresentation.objects(a, "entries"));
        var recipes = obj(a, "recipes");
        entries.sort(Comparator.comparingInt(e -> text(e, "period").length()));
        var hidden = new HashSet<String>();
        for (var entry : entries) {
            var id = text(entry, "id");
            var recipe = obj(recipes, id);
            if (hidden.contains(id) || !Boolean.TRUE.equals(recipe.get("sealed"))) continue;
            var next = new ArrayDeque<>(inputs(recipe));
            while (!next.isEmpty()) {
                var child = next.pop();
                if (hidden.add(child)) next.addAll(inputs(obj(recipes, child)));
            }
        }
        return CatalogPresentation.objects(a, "entries").stream()
                .map(e -> text(e, "id"))
                .filter(id -> !hidden.contains(id))
                .toList();
    }

    private static List<String> inputs(Map<String, Object> recipe) {
        return CatalogPresentation.objects(obj(recipe, "rollup"), "inputs").stream()
                .map(i -> text(i, "info_hash"))
                .toList();
    }

    /**
     * Request hashes only for inputs actually needed, preferring a verified, unmodified sealed
     * month.
     */
    private static Object sources(Map<String, Object> a) {
        var groups = new TreeMap<String, TreeMap<String, Map<String, Object>>>();
        for (var e : CatalogPresentation.objects(a, "entries")) {
            var period = text(e, "period");
            groups.computeIfAbsent(period.substring(0, 6), k -> new TreeMap<>()).put(period, e);
        }
        var verified = obj(a, "verified");
        var sealed = obj(a, "sealed");
        var receipts = new ArrayList<String>();
        var wanted = new ArrayList<String>();
        var selected = new ArrayList<String>();
        for (var g : groups.entrySet()) {
            var month = g.getValue().remove(g.getKey());
            var days = g.getValue().values();
            if (month != null) {
                String id = text(month, "id");
                var monthSources = obj(month, "daily_sources");
                boolean fresh =
                        days.stream()
                                .allMatch(
                                        d ->
                                                !Boolean.TRUE.equals(d.get("sparse"))
                                                        && Objects.equals(
                                                                monthSources.get(d.get("date")),
                                                                obj(d, "daily_sources")
                                                                        .get(d.get("date"))));
                if (fresh && !Boolean.TRUE.equals(month.get("sparse"))) {
                    if (!verified.containsKey(id)) {
                        wanted.add(id);
                        continue;
                    }
                    if (Boolean.TRUE.equals(verified.get(id))) {
                        if (!sealed.containsKey(id)) {
                            receipts.add(id);
                            continue;
                        }
                        if (Boolean.TRUE.equals(sealed.get(id))) {
                            var dates = CatalogManifest.bounds(g.getKey());
                            boolean covered;
                            try {
                                complete(
                                        a,
                                        list(month, "days"),
                                        dates.start().toString(),
                                        dates.end().toString());
                                covered = true;
                            } catch (IllegalArgumentException incomplete) {
                                covered = false;
                            }
                            if (covered) {
                                selected.add(id);
                                continue;
                            }
                        }
                    }
                }
                var known = new HashSet<>(PublicationPolicy.<String>list(month, "days"));
                for (var d : days) known.remove(d.get("date"));
                require(
                        !Boolean.TRUE.equals(month.get("sparse")) && known.isEmpty(),
                        "Verified daily inputs cannot replace the known monthly package: "
                                + g.getKey());
            }
            for (var entry : days) {
                var id = text(entry, "id");
                if (!verified.containsKey(id)) wanted.add(id);
                else {
                    require(
                            Boolean.TRUE.equals(verified.get(id)),
                            "Daily file is missing, changed, or stale: " + entry.get("date"));
                    selected.add(id);
                }
            }
        }
        require(
                !wanted.isEmpty() || !receipts.isEmpty() || !selected.isEmpty(),
                "No verified market files available for aggregation");
        return Map.of("verify", wanted, "receipts", receipts, "sources", selected);
    }
}
