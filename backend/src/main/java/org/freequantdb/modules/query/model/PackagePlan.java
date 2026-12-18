package org.freequantdb.modules.query.model;

import org.freequantdb.interfaces.sdk.ManagementDomain;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.util.*;

/**
 * Plan native catalog inspection first, then select ready and remote packages from its file facts.
 */
@Service
public class PackagePlan implements ManagementDomain {
    private final ObjectMapper mapper;

    public PackagePlan(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public Set<String> operations() {
        return Set.of("query.packageRange", "query.packageEligible", "query.packagePlan");
    }

    record Candidate(
            int index,
            String period,
            String kind,
            String start,
            String end,
            List<String> days,
            boolean sparse,
            Long size,
            String local,
            boolean current,
            boolean supersedes) {}

    record Range(
            List<Candidate> entries,
            String start,
            String end,
            List<String> calendar,
            boolean year,
            boolean month,
            String granularity,
            Object fallback) {}

    record Eligible(
            List<Integer> candidates,
            List<Integer> daily,
            Set<Integer> stale,
            String kind,
            boolean fallback) {}

    record Final(
            List<Candidate> entries, String start, String end, String expected, String preferred) {}

    public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "query.packageRange" -> scope(mapper.convertValue(args, Range.class));
            case "query.packageEligible" -> eligible(mapper.convertValue(args, Eligible.class));
            case "query.packagePlan" -> select(mapper.convertValue(args, Final.class));
            default -> throw new IllegalArgumentException("Unknown package planning operation");
        };
    }

    private static Set<String> dates(Candidate c, String start, String end) {
        var dates = new HashSet<String>();
        if (c.sparse()) {
            String a = start == null || start.compareTo(c.start()) < 0 ? c.start() : start;
            String b = end == null || end.compareTo(c.end()) > 0 ? c.end() : end;
            for (LocalDate d = LocalDate.parse(a), last = LocalDate.parse(b);
                    !d.isAfter(last);
                    d = d.plusDays(1)) dates.add(d.toString());
        } else {
            for (String d : c.days())
                if ((start == null || d.compareTo(start) >= 0)
                        && (end == null || d.compareTo(end) <= 0)) dates.add(d);
        }
        return dates;
    }

    private static Object scope(Range query) {
        String preferred = query.month() ? "month" : query.year() ? "year" : "day";
        String expected =
                query.granularity() == null
                        ? Boolean.TRUE.equals(query.fallback()) ? preferred : "auto"
                        : query.granularity();
        if (!Set.of("auto", "day", "month", "year").contains(expected)
                || !(query.fallback() instanceof Boolean))
            throw new IllegalArgumentException(
                    "Invalid download granularity or daily fallback option");
        var candidates = new ArrayList<Integer>();
        var daily = new ArrayList<Integer>();
        var kinds = new TreeSet<String>();
        var published = new HashSet<String>();
        for (var c : query.entries()) {
            var days = dates(c, query.start(), query.end());
            if (days.isEmpty()) continue;
            kinds.add(c.kind());
            published.addAll(days);
            if (c.kind().equals("day")) daily.add(c.index());
            if (expected.equals("auto") || expected.equals(c.kind())) candidates.add(c.index());
        }
        var unknown =
                query.calendar().stream()
                        .filter(
                                d ->
                                        (query.start() == null || d.compareTo(query.start()) >= 0)
                                                && (query.end() == null
                                                        || d.compareTo(query.end()) <= 0)
                                                && !published.contains(d))
                        .toList();
        return Map.of(
                "candidates",
                candidates,
                "daily",
                daily,
                "expected_kind",
                expected,
                "preferred",
                preferred,
                "available_granularities",
                kinds,
                "source_unpublished",
                unknown,
                "calendar",
                query.calendar().isEmpty() ? "pending" : "known_within_declared_range");
    }

    private static Object eligible(Eligible q) {
        var ready = q.candidates().stream().filter(i -> !q.stale().contains(i)).toList();
        boolean fallback = Set.of("month", "year").contains(q.kind()) && ready.isEmpty();
        var result = new LinkedHashMap<String, Object>();
        result.put("eligible", fallback && q.fallback() ? q.daily() : ready);
        result.put("fallback_required", fallback);
        result.put("daily_fallback_selected", fallback && q.fallback());
        result.put(
                "fallback_reason",
                fallback
                        ? "Corresponding independent package unavailable or stale; choose daily"
                              + " torrents explicitly"
                        : null);
        return result;
    }

    private static Object select(Final q) {
        var order = new ArrayList<>(q.entries());
        var actions = new HashMap<Integer, String>();
        for (var c : order)
            actions.put(
                    c.index(),
                    "verified_cached".equals(c.local()) && c.current()
                            ? "ready"
                            : c.supersedes() ? "revision" : "verify_or_download");
        if (q.expected().equals("auto")) {
            var days = new HashMap<Integer, Set<String>>();
            for (var c : order) days.put(c.index(), dates(c, q.start(), q.end()));
            order.sort(
                    Comparator.<Candidate, Boolean>comparing(
                                    c -> !actions.get(c.index()).equals("ready"))
                            .thenComparingInt(c -> -days.get(c.index()).size())
                            .thenComparing(c -> !c.kind().equals(q.preferred()))
                            .thenComparing(
                                    Candidate::size,
                                    Comparator.nullsLast(Comparator.naturalOrder()))
                            .thenComparingInt(c -> -c.period().length()));
            var covered = new HashSet<String>();
            order.removeIf(c -> !covered.addAll(days.get(c.index())));
            order.sort(Comparator.comparing(Candidate::start));
        }
        boolean known = true;
        long total = 0;
        var selected = new ArrayList<>();
        for (var c : order) {
            String action = actions.get(c.index());
            selected.add(Map.of("index", c.index(), "action", action, "local", c.local()));
            if (!action.equals("ready")) {
                if (c.size() == null) known = false;
                else total += c.size();
            }
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("items", selected);
        result.put("bytes", known ? total : null);
        result.put("catalog_empty", order.isEmpty());
        return result;
    }
}
