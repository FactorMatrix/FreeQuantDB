package org.freequantdb.modules.query.service;

import org.freequantdb.interfaces.sdk.ManagementDomain;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.stereotype.Service;

import java.util.*;

/**
 * File-check and repair policy; native observation, hashes and transactional writes stay in the
 * data root.
 */
@Service
public class InspectionPolicy implements ManagementDomain {
    private final ObjectMapper mapper;

    public InspectionPolicy(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public Set<String> operations() {
        return Set.of(
                "quality.targets",
                "quality.report",
                "quality.stat",
                "quality.deep",
                "quality.passed");
    }

    record Candidate(String hash, String period, List<String> days, boolean stale) {}

    record Targets(
            List<Candidate> choices,
            List<Candidate> selected,
            String from,
            String to,
            String preferred) {}

    record Row(
            String file,
            String format,
            String quality,
            String bt,
            List<String> reasons,
            Long size) {}

    record Report(List<Row> files, List<String> records, List<String> dates, String coverage) {}

    record Deep(
            Map<String, Object> baseline,
            Boolean digestMatch,
            String pieces,
            boolean sparse,
            boolean units,
            boolean attempted,
            Long rows,
            String contentError) {}

    public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "quality.targets" -> targets(mapper.convertValue(args, Targets.class));
            case "quality.report" -> report(mapper.convertValue(args, Report.class));
            case "quality.stat" -> stat(args);
            case "quality.deep" -> deep(mapper.convertValue(args, Deep.class));
            case "quality.passed" ->
                    List.of("file", "format", "quality", "bt_pieces").stream()
                            .allMatch(key -> "verified".equals(args.get(key)));
            default -> throw new IllegalArgumentException("Unknown inspection operation");
        };
    }

    private static Object stat(Map<String, Object> args) {
        var result =
                new LinkedHashMap<String, Object>(
                        Map.of(
                                "file",
                                "missing",
                                "format",
                                "pending",
                                "quality",
                                "pending",
                                "bt_pieces",
                                "pending",
                                "reason",
                                List.of()));
        if (!Boolean.TRUE.equals(args.get("present")))
            result.put("reason", List.of("published_but_local_missing"));
        else if (!Boolean.TRUE.equals(args.get("sizeMatches"))) {
            result.put("file", "damaged");
            result.put("reason", List.of("size_mismatch"));
        } else {
            boolean fresh = Boolean.TRUE.equals(args.get("fresh")),
                    full = fresh && Boolean.TRUE.equals(args.get("full"));
            result.put("file", fresh ? "verified_cached" : "recheck_required");
            if (full) {
                result.put("format", "verified_cached");
                result.put("quality", "verified_cached");
            } else if (fresh) result.put("bt_pieces", "verified_cached");
        }
        return result;
    }

    private static Object deep(Deep f) {
        var result = new LinkedHashMap<>(f.baseline());
        var reasons = new ArrayList<String>();
        result.put("reason", reasons);
        result.put("sha256", "not_provided");
        if (Boolean.FALSE.equals(f.digestMatch())) {
            result.put("file", "damaged");
            result.put("sha256", "damaged");
            reasons.add("sha256_mismatch");
            return Map.of("result", result, "inspect", false);
        }
        if (Boolean.TRUE.equals(f.digestMatch())) {
            result.put("file", "verified");
            result.put("sha256", "verified");
            result.put("integrity", "sha256");
        }
        switch (f.pieces()) {
            case "verified" -> {
                result.put("bt_pieces", "verified");
                if (f.digestMatch() == null) {
                    result.put("file", "verified");
                    result.put("integrity", "bt_pieces");
                }
            }
            case "damaged" -> {
                result.put("bt_pieces", "damaged");
                reasons.add("piece_hash_mismatch");
                if (f.digestMatch() == null) result.put("file", "damaged");
            }
            default -> reasons.add(f.pieces());
        }
        boolean inspect = !f.sparse() || f.pieces().equals("verified");
        if (inspect && f.attempted()) {
            if (f.contentError() != null) {
                result.put("format", "invalid");
                result.put("quality", "invalid");
                reasons.add("source_content_invalid: " + f.contentError());
            } else {
                result.put("format", "verified");
                if (f.rows() == null) reasons.add("pending_trading_day_index");
                else {
                    result.put("rows", f.rows());
                    result.put("quality", "verified");
                    if (f.sparse() && !f.units()) {
                        result.put("quality", "pending");
                        reasons.add("pending_units");
                    }
                }
            }
        }
        return Map.of("result", result, "inspect", inspect);
    }

    private static Object targets(Targets t) {
        var selected = new LinkedHashSet<String>();
        var covered = new HashSet<String>();
        for (var c : t.selected()) {
            selected.add(c.hash());
            if (!c.stale()) covered.addAll(c.days());
        }
        var byDay = new TreeMap<String, List<Candidate>>();
        for (var c : t.choices()) {
            if (!c.stale())
                for (String day : c.days()) {
                    if ((t.from() == null || day.compareTo(t.from()) >= 0)
                            && (t.to() == null || day.compareTo(t.to()) <= 0))
                        byDay.computeIfAbsent(day, k -> new ArrayList<>()).add(c);
                }
        }
        int preferred =
                switch (t.preferred()) {
                    case "year" -> 4;
                    case "month" -> 6;
                    case "day" -> 8;
                    default -> 0;
                };
        var order =
                Comparator.<Candidate, Boolean>comparing(c -> c.period().length() != preferred)
                        .thenComparingInt(c -> -c.period().length());
        byDay.forEach(
                (day, prospects) -> {
                    if (!covered.contains(day)) {
                        var c = Collections.min(prospects, order);
                        selected.add(c.hash());
                        covered.addAll(c.days());
                    }
                });
        return selected;
    }

    private static Object report(Report r) {
        var repairs = new ArrayList<Integer>();
        var blocked = new ArrayList<Integer>();
        var stale = new ArrayList<Integer>();
        var gaps = new ArrayList<Integer>();
        var unpublished = new ArrayList<Integer>();
        long size = 0;
        boolean knownSize = true;
        int verified = 0;
        int anomalies = 0;
        for (int i = 0; i < r.files().size(); i++) {
            var f = r.files().get(i);
            boolean ready = Set.of("verified", "verified_cached").contains(f.file());
            if (ready) verified++;
            if ("damaged".equals(f.file())
                    || "invalid".equals(f.format())
                    || "invalid".equals(f.quality())
                    || "damaged".equals(f.bt())) anomalies++;
            if ("invalid".equals(f.format())) blocked.add(i);
            else if (!ready) {
                repairs.add(i);
                if (f.size() == null) knownSize = false;
                else size += f.size();
            }
            if (f.reasons().contains("aggregate_source_revision")) stale.add(i);
        }
        for (int i = 0; i < r.records().size(); i++)
            if (Set.of("source_record_gap", "metadata_conflict").contains(r.records().get(i)))
                gaps.add(i);
        for (int i = 0; i < r.dates().size(); i++)
            if ("source_unpublished".equals(r.dates().get(i))) unpublished.add(i);
        var result = new LinkedHashMap<String, Object>();
        result.put(
                "summary",
                Map.of(
                        "published",
                        r.files().size(),
                        "file_verified",
                        verified,
                        "anomalies",
                        anomalies));
        result.put("items", repairs);
        result.put("blocked", blocked);
        result.put("stale", stale);
        result.put("gaps", gaps);
        result.put("unpublished", unpublished);
        result.put("bytes", knownSize ? size : null);
        result.put("pending", !"known".equals(r.coverage()));
        return result;
    }
}
