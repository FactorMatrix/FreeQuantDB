package org.freequantdb.modules.query.service;

import org.freequantdb.common.SdkOperation;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.util.*;

/** Plans coverage and BT identities from catalog declarations and verified native file evidence. */
@Service
public class RangePlanner {
    record Package(
            String period,
            String hash,
            long bytes,
            Map<String, Long> rows,
            Map<String, String> inputs) {}

    record Release(String hash, String period, Set<String> days, Map<String, String> digests) {}

    record Range(
            String start,
            String end,
            String lower,
            String upper,
            String latest,
            boolean index,
            boolean source,
            Set<String> calendar,
            Set<String> empty,
            List<Package> packages,
            Map<String, Set<String>> verified,
            Map<String, String> trusted,
            Map<String, String> aliases,
            List<Release> releases,
            boolean timeless) {
        Range(
                String start,
                String end,
                String lower,
                String upper,
                String latest,
                boolean index,
                boolean source,
                Set<String> calendar,
                Set<String> empty,
                List<Package> packages,
                Map<String, Set<String>> verified,
                Map<String, String> trusted,
                Map<String, String> aliases,
                List<Release> releases) {
            this(start, end, lower, upper, latest, index, source, calendar, empty, packages,
                    verified, trusted, aliases, releases, false);
        }
    }

    record Owner(Package pack, long count) {}

    private final ObjectMapper mapper;

    public RangePlanner(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @SdkOperation("query.range")
    public Object queryRange(Map<String, Object> args) {
        return plan(mapper.convertValue(args, Range.class));
    }

    private static boolean within(String day, String start, String end) {
        return (start == null || day.compareTo(start) >= 0)
                && (end == null || day.compareTo(end) <= 0);
    }

    private static TreeSet<String> between(Set<String> values, String start, String end) {
        var result = new TreeSet<String>();
        for (String value : values) if (within(value, start, end)) result.add(value);
        return result;
    }

    private static boolean containsRange(SortedSet<String> days, String start, String end) {
        return start != null
                && end != null
                && !days.isEmpty()
                && within(start, days.first(), days.last())
                && within(end, days.first(), days.last());
    }

    static boolean past(String start, String end, String upper, String latest) {
        String bound = upper == null ? latest : upper;
        return start != null && (bound == null || start.compareTo(bound) > 0)
                || end != null && (bound == null || end.compareTo(bound) > 0);
    }

    static Map<String, Object> plan(Range in) {
        String start = in.start(), end = in.end();
        var owners = new TreeMap<String, Owner>();
        var packages = new HashMap<String, Package>();
        var byHash = new HashMap<String, Package>();
        for (Package p :
                in.packages().stream()
                        .sorted(Comparator.comparingInt(p -> p.period().length()))
                        .toList()) {
            packages.put(p.period(), p);
            if (p.hash() != null) byHash.put(p.hash(), p);
            for (var e : p.rows().entrySet()) {
                if (within(e.getKey(), start, end) && within(e.getKey(), in.lower(), in.upper()))
                    owners.put(e.getKey(), new Owner(p, e.getValue()));
            }
        }
        var empty = between(in.empty(), start, end);
        var local = new HashMap<String, Set<String>>(in.verified());
        var registered = new TreeSet<String>();
        var releases = new HashMap<String, Release>();
        for (var r : in.releases()) {
            releases.put(r.hash(), r);
            registered.addAll(between(r.days(), start, end));
        }
        for (var source : in.trusted().entrySet()) {
            var release = releases.get(source.getKey());
            Set<String> days;
            if (source.getValue().equals("declared")) days = between(release.days(), start, end);
            else {
                days = new TreeSet<>();
                for (var row : packages.get(release.period()).rows().entrySet())
                    if (row.getValue() > 0 && within(row.getKey(), start, end))
                        days.add(row.getKey());
            }
            local.put(source.getKey(), days);
        }
        var observed = new TreeSet<String>();
        local.values().forEach(observed::addAll);
        var known = new TreeSet<>(owners.keySet());
        known.addAll(empty);
        known.addAll(observed);
        known.addAll(registered);
        boolean past = past(start, end, in.upper(), in.latest());
        boolean needsLatest = end == null && in.source();
        if (start == null) {
            start = in.lower() != null ? in.lower() : known.isEmpty() ? null : known.first();
            if (in.index() && end != null && (start == null || start.compareTo(end) > 0))
                start = end;
        }
        if (end == null) {
            end = in.upper() != null ? in.upper() : known.isEmpty() ? null : known.last();
            if (in.index() && start != null && (end == null || end.compareTo(start) < 0))
                end = start;
        }
        var calendar = new TreeSet<>(in.calendar());
        var expected = between(calendar, start, end);
        var gaps = new TreeSet<>(expected);
        gaps.removeAll(known);
        if (in.index() && start != null && end != null && !in.timeless()) {
            gaps.clear();
            for (LocalDate d = LocalDate.parse(start), last = LocalDate.parse(end);
                    !d.isAfter(last);
                    d = d.plusDays(1)) {
                String day = d.toString();
                if (in.lower() != null) {
                    if (!owners.containsKey(day) && !empty.contains(day)) gaps.add(day);
                } else if (!known.contains(day)
                        && (calendar.isEmpty()
                                || in.source()
                                || !within(day, calendar.first(), calendar.last())
                                || expected.contains(day))) gaps.add(day);
            }
        } else if (in.timeless()) {
            gaps.clear();
        }
        var data = new TreeSet<String>();
        owners.forEach(
                (d, o) -> {
                    if (o.count() > 0) data.add(d);
                    else empty.add(d);
                });
        empty.removeAll(data);
        if (in.lower() == null) {
            var standalone = new HashSet<>(registered);
            standalone.addAll(observed);
            standalone.removeAll(owners.keySet());
            standalone.removeAll(empty);
            data.addAll(standalone);
            standalone.removeAll(observed);
            gaps.addAll(standalone);
        }
        var sources = new TreeMap<String, String>();
        var selected =
                select(owners, packages, byHash, releases, local, in.aliases(), sources, gaps);
        boolean bounded = start != null && end != null && start.compareTo(end) <= 0;
        boolean calendarRange = containsRange(calendar, start, end);
        boolean fullyEmpty =
                bounded
                        && data.isEmpty()
                        && gaps.isEmpty()
                        && (LocalDate.parse(start)
                                        .datesUntil(LocalDate.parse(end).plusDays(1))
                                        .allMatch(d -> empty.contains(d.toString()))
                                || (calendarRange && expected.isEmpty()));
        boolean knownRange = calendarRange || containsRange(observed, start, end);
        boolean needsCatalog = !in.index() && !fullyEmpty && (!knownRange || !gaps.isEmpty());
        if (needsCatalog && bounded && !knownRange) {
            var edges = new TreeSet<>(known);
            edges.addAll(calendar);
            if (!edges.isEmpty())
                LocalDate.parse(start)
                        .datesUntil(LocalDate.parse(end).plusDays(1))
                        .forEach(
                                d -> {
                                    String day = d.toString();
                                    if (!within(day, edges.first(), edges.last())) gaps.add(day);
                                });
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("start", start);
        out.put("end", end);
        out.put("catalog_known", in.index());
        out.put("needs_catalog", needsCatalog || (past && in.source()));
        out.put("needs_latest", needsLatest);
        out.put("empty", fullyEmpty);
        out.put("data_days", data);
        out.put("unavailable_days", gaps);
        out.put("periods", selected);
        out.put("source_hashes", sources);
        return out;
    }

    private static List<String> select(
            Map<String, Owner> owners,
            Map<String, Package> packages,
            Map<String, Package> byHash,
            Map<String, Release> releases,
            Map<String, Set<String>> local,
            Map<String, String> aliases,
            Map<String, String> sources,
            Set<String> gaps) {
        var equivalents = new HashMap<String, List<String>>();
        local.forEach(
                (hash, days) -> {
                    var release = releases.get(hash);
                    if (release != null)
                        for (String d : days) {
                            String digest = release.digests().get(d);
                            if (digest != null)
                                equivalents
                                        .computeIfAbsent(d + digest, k -> new ArrayList<>())
                                        .add(hash);
                        }
                });
        var pending = new HashMap<String, Set<String>>();
        for (var e : owners.entrySet()) {
            var winner = e.getValue();
            if (winner.count() == 0) continue;
            String d = e.getKey(), stamp = d.replace("-", "");
            var identities = new TreeSet<String>();
            if (winner.pack().hash() != null) identities.add(winner.pack().hash());
            var pairs = new ArrayList<List<String>>();
            for (int n : List.of(4, 6)) {
                var parent = packages.get(stamp.substring(0, n));
                if (parent == null
                        || parent.hash() == null
                        || !Objects.equals(parent.rows().get(d), winner.count())) continue;
                String child =
                        parent.inputs()
                                .getOrDefault(stamp, parent.inputs().get(stamp.substring(0, 6)));
                if (child != null) pairs.add(List.of(parent.hash(), child));
            }
            // A declared day, month and year form a chain of at most two links.
            for (int pass = 0; pass < 2; pass++)
                for (var pair : pairs)
                    if (identities.contains(pair.get(0)) || identities.contains(pair.get(1)))
                        identities.addAll(pair);
            var original = releases.get(winner.pack().hash());
            if (original != null && original.digests().containsKey(d))
                identities.addAll(
                        equivalents.getOrDefault(d + original.digests().get(d), List.of()));
            String alias = aliases.get(winner.pack().period());
            if (alias != null) identities.add(alias);
            String ready =
                    identities.stream()
                            .filter(h -> local.getOrDefault(h, Set.of()).contains(d))
                            .max(Comparator.comparingInt(h -> releases.get(h).period().length()))
                            .orElse(null);
            if (ready != null) {
                sources.put(d, ready);
                continue;
            }
            boolean found = false;
            for (String hash : identities) {
                var p = byHash.get(hash);
                if (p != null && Objects.equals(p.rows().get(d), winner.count())) {
                    found = true;
                    pending.computeIfAbsent(hash, key -> new HashSet<>()).add(d);
                }
            }
            if (!found) gaps.add(d);
        }
        var order = new ArrayList<>(pending.keySet());
        order.sort(
                Comparator.<String>comparingDouble(
                                h -> (double) byHash.get(h).bytes() / pending.get(h).size())
                        .thenComparingInt(h -> -pending.get(h).size())
                        .thenComparing(h -> h));
        var selected = new ArrayList<String>();
        for (String h : order) {
            boolean used = false;
            for (String d : pending.get(h)) if (sources.putIfAbsent(d, h) == null) used = true;
            if (used) selected.add(byHash.get(h).period());
        }
        return selected;
    }
}
