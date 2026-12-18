package org.freequantdb.modules.query.service;

import org.freequantdb.interfaces.sdk.ManagementDomain;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.stereotype.Service;

import java.util.*;

/** Resolve exact local revisions using only inspected package metadata and per-day digests. */
@Service
public class LocalSources implements ManagementDomain {
    record Source(
            String hash,
            String period,
            boolean sparse,
            long version,
            String start,
            String end,
            boolean indexed,
            List<String> available,
            List<String> declared,
            Map<String, String> digests) {}

    record Query(
            List<String> days,
            Map<String, String> pins,
            Map<String, String> daily,
            List<Source> sources) {}

    private final ObjectMapper mapper;

    public LocalSources(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public Set<String> operations() {
        return Set.of("query.sources");
    }

    public Object handle(String operation, Map<String, Object> args) {
        return choose(mapper.convertValue(args, Query.class));
    }

    static Object choose(Query query) {
        var wanted = new TreeSet<>(query.days());
        var byDay = new HashMap<String, List<Source>>();
        var held = new HashSet<String>();
        for (var s : query.sources()) {
            for (String d : s.available())
                byDay.computeIfAbsent(d, key -> new ArrayList<>()).add(s);
            held.addAll(s.declared());
            if (s.sparse() && !s.indexed())
                held.addAll(wanted.subSet(s.start(), true, s.end(), true));
        }
        var order =
                Comparator.<Source>comparingInt(s -> -s.period().length())
                        .thenComparing(Source::sparse)
                        .thenComparing(Comparator.comparingLong(Source::version).reversed());
        var chosen = new LinkedHashMap<String, String>();
        var missing = new ArrayList<String>();
        var stale = new ArrayList<String>();
        for (String day : query.days()) {
            var candidates = byDay.getOrDefault(day, List.of());
            String pin = query.pins().get(day);
            boolean rich =
                    pin == null
                            || candidates.stream()
                                    .anyMatch(s -> pin.equals(s.hash()) && !s.sparse());
            var digests = new HashSet<String>();
            Source best = null;
            for (var source : candidates) {
                String digest = source.digests().get(day);
                String required = query.daily().get(day);
                if (rich && required != null && !required.equals(digest)) continue;
                if (rich && digest != null) digests.add(digest);
                if (pin != null && !pin.equals(source.hash())) continue;
                if (best == null || order.compare(source, best) < 0) best = source;
            }
            if (digests.size() > 1) return Map.of("conflict", day);
            if (best != null) chosen.put(day, best.hash());
            else (held.contains(day) ? stale : missing).add(day);
        }
        return Map.of("chosen", chosen, "missing", missing, "stale", stale);
    }
}
