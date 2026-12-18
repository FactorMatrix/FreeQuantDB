package org.freequantdb.modules.query.service;

import org.freequantdb.interfaces.sdk.ManagementDomain;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.util.*;

/** Distinguish calendar, declared instruments and observed record counts. */
@Service
public class MarketCoverage implements ManagementDomain {
    private static final Set<String> INACTIVE = Set.of("suspended", "not_listed", "expired");
    private final ObjectMapper mapper;

    public MarketCoverage(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public Set<String> operations() {
        return Set.of("quality.coverage", "quality.records", "query.records");
    }

    public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "quality.coverage" -> coverage(mapper.convertValue(args, Audit.class));
            case "quality.records" -> grade(mapper.convertValue(args, Records.class), false);
            case "query.records" -> grade(mapper.convertValue(args, Records.class), true);
            default -> throw new IllegalArgumentException("Unknown coverage operation");
        };
    }

    record Entry(String period, String hash, List<String> days, boolean sparse, boolean observed) {}

    record Audit(
            String start,
            String end,
            List<Entry> published,
            List<Entry> local,
            TreeSet<String> calendar) {}

    record Record(
            String date, String symbol, Map<String, Object> spec, Long actual, boolean sparse) {}

    record Records(List<Record> rows) {}

    private static Map<String, String> owners(List<Entry> entries) {
        var byDay = new LinkedHashMap<String, String>();
        for (var e :
                entries.stream().sorted(Comparator.comparingInt(e -> e.period().length())).toList())
            for (String d : e.days()) byDay.put(d, e.hash());
        return byDay;
    }

    static Object coverage(Audit a) {
        var published = owners(a.published());
        var available = owners(a.local());
        var sparse = new HashMap<String, Boolean>();
        for (var p : a.published()) if (p.sparse()) sparse.put(p.period(), p.observed());
        var days = new TreeSet<>(published.keySet());
        String start = a.start() != null ? a.start() : days.isEmpty() ? null : days.first();
        String end = a.end() != null ? a.end() : days.isEmpty() ? null : days.last();
        var cal = a.calendar();
        boolean known =
                !cal.isEmpty()
                        && start != null
                        && end != null
                        && start.compareTo(cal.first()) >= 0
                        && end.compareTo(cal.last()) <= 0;
        var expected = new HashSet<String>();
        for (String d : cal)
            if ((start == null || start.compareTo(d) <= 0)
                    && (end == null || d.compareTo(end) <= 0)) expected.add(d);
        var range = days;
        if (start != null && end != null) {
            range = new TreeSet<>();
            for (LocalDate d = LocalDate.parse(start), last = LocalDate.parse(end);
                    !d.isAfter(last);
                    d = d.plusDays(1)) range.add(d.toString());
        }
        var rows = new ArrayList<>();
        for (String day : range) {
            String status;
            if (known && !expected.contains(day)) status = "closed";
            else if (published.containsKey(day))
                status = available.containsKey(day) ? "local" : "published_but_local_missing";
            else {
                String stamp = day.replace("-", "");
                var evidence = new ArrayList<Boolean>();
                for (int length : List.of(4, 6, 8)) {
                    var observed = sparse.get(stamp.substring(0, length));
                    if (observed != null) evidence.add(observed);
                }
                if (evidence.isEmpty()) status = known ? "source_unpublished" : "pending_calendar";
                else
                    status =
                            known && !evidence.contains(false)
                                    ? "source_record_gap"
                                    : "pending_trading_dates";
            }
            rows.add(Map.of("date", day, "status", status));
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("status", known ? "known" : "pending_calendar");
        result.put("denominator", known ? expected.size() : null);
        expected.retainAll(available.keySet());
        result.put("numerator", known ? expected.size() : null);
        result.put(
                "basis", known ? "explicit dataset calendar (bounded range)" : "待确认：缺少范围内可信交易日历");
        result.put("days", rows);
        var requested = new LinkedHashMap<String, String>();
        for (String day : published.keySet())
            if (range.contains(day)) requested.put(day, available.get(day));
        result.put("sources", requested);
        return result;
    }

    static Object grade(Records input, boolean query) {
        var records = new ArrayList<>();
        var gaps = new ArrayList<>();
        var legal = new ArrayList<>();
        var uncertain = new ArrayList<>();
        for (Record r : input.rows()) {
            var spec = r.spec() == null ? Map.<String, Object>of() : r.spec();
            String status = String.valueOf(spec.get("status"));
            var expected = (Number) spec.get("expected_rows");
            boolean inactive = INACTIVE.contains(status);
            var item = new LinkedHashMap<String, Object>();
            item.put("date", r.date());
            if (query) {
                item.put("instrument", r.symbol());
                if (inactive) {
                    var absent = new LinkedHashMap<>(item);
                    absent.put("basis", spec);
                    legal.add(absent);
                    if (r.actual() != 0) {
                        item.put("reason", "metadata_conflict");
                        gaps.add(item);
                    }
                } else if (expected != null && r.actual() != expected.longValue()) {
                    item.put("actual", r.actual());
                    item.put("expected", expected);
                    gaps.add(item);
                } else if (r.sparse() && r.actual() == 0) uncertain.add(item);
            } else if (r.symbol() == null) {
                item.put("status", "pending_instrument_metadata");
                records.add(item);
            } else {
                boolean observed = r.actual() != null;
                String label =
                        inactive
                                ? observed && r.actual() != 0
                                        ? "metadata_conflict"
                                        : "legal_no_data"
                                : "trading".equals(status) && expected != null && observed
                                        ? r.actual() == expected.longValue()
                                                ? "verified"
                                                : "source_record_gap"
                                        : "pending_record_metadata";
                item.put("symbol", r.symbol());
                item.put("status", label);
                item.put("actual", r.actual());
                item.put("expected", expected);
                item.put("basis", spec);
                records.add(item);
            }
        }
        return query ? Map.of("gaps", gaps, "legal", legal, "uncertain", uncertain) : records;
    }
}
