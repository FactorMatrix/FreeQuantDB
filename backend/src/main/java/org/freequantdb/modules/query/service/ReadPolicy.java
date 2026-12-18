package org.freequantdb.modules.query.service;

import org.freequantdb.interfaces.sdk.ManagementDomain;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.stereotype.Service;

import java.util.*;

/** Shared decisions for offline, partial and automatic download requests. */
@Service
public class ReadPolicy implements ManagementDomain {
    private final ObjectMapper mapper;

    public ReadPolicy(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public Set<String> operations() {
        return Set.of("query.policy", "query.readiness", "query.external", "query.candidate", "sdk.plan_policy");
    }

    record Plan(
            boolean empty,
            List<String> data,
            List<String> gaps,
            String scope,
            boolean catalogKnown,
            boolean needsCatalog,
            boolean latest,
            boolean packages,
            boolean partial,
            boolean auto) {}

    record Files(
            boolean partial,
            int chosen,
            List<String> unindexed,
            List<String> unavailable,
            List<String> missing,
            List<String> stale) {}

    record Package(String period, Map<String, Long> rows) {}

    record External(String start, String end, List<Package> packages) {}

    public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "sdk.plan_policy" -> fromPlan(mapper.convertValue(args.get("plan"), new com.fasterxml.jackson.core.type.TypeReference<>() {}),
                    Boolean.TRUE.equals(args.get("partial")), Boolean.TRUE.equals(args.get("auto")));
            case "query.policy" -> policy(mapper.convertValue(args, Plan.class));
            case "query.readiness" -> readiness(mapper.convertValue(args, Files.class));
            case "query.external" -> external(mapper.convertValue(args, External.class));
            case "query.candidate" ->
                    candidate(args.get("local"), args.get("version"), Boolean.TRUE.equals(args.get("localHash")), Boolean.TRUE.equals(args.get("sha")));
            default -> throw new IllegalArgumentException("Unknown read policy");
        };
    }

    static boolean candidate(Object local, Object version, boolean localHash, boolean sha) {
        return "available".equals(local) && ("current".equals(version) || !localHash && sha);
    }

    @SuppressWarnings("unchecked")
    static Map<String,Object> fromPlan(Map<String,Object> plan, boolean partial, boolean auto) {
        return policy(new Plan(Boolean.TRUE.equals(plan.get("empty")), List.copyOf((Collection<String>) plan.get("data_days")),
                List.copyOf((Collection<String>) plan.get("unavailable_days")), plan.get("dataset") + "/" + plan.get("frequency"),
                Boolean.TRUE.equals(plan.get("catalog_known")), Boolean.TRUE.equals(plan.get("needs_catalog")),
                Boolean.TRUE.equals(plan.get("needs_latest")), !((Collection<?>) plan.getOrDefault("missing_packages", List.of())).isEmpty(),
                partial, auto));
    }

    static Map<String,Object> policy(Plan p) {
        var gaps = new HashSet<>(p.gaps());
        var available = p.data().stream().filter(d -> !gaps.contains(d)).toList();
        String status =
                p.empty()
                        ? "empty"
                        : available.isEmpty() ? "no_data" : gaps.isEmpty() ? "complete" : "partial";
        String error = null;
        if (!gaps.isEmpty() && !p.partial())
            error =
                    "No available data for "
                            + gaps.size()
                            + " date(s), including "
                            + String.join(", ", p.gaps().stream().limit(5).toList());
        else if (p.needsCatalog() && !p.partial())
            error = "Local coverage cannot establish the requested range for " + p.scope();
        else if (p.data().isEmpty() && !p.empty())
            error = "No verified or published data for " + p.scope() + " in the requested range";
        else if (p.packages() && !p.partial())
            error = "Missing verified local packages for " + p.scope();
        var out = new LinkedHashMap<String, Object>();
        out.put("status", status);
        out.put("error", error);
        out.put("days", p.catalogKnown() || p.empty() ? available : null);
        out.put("fetch", p.auto() && (p.packages() || p.latest() || p.needsCatalog()));
        out.put("requireComplete", !p.partial());
        out.put("pinSources", p.catalogKnown());
        out.put("refresh", p.latest() || p.needsCatalog());
        out.put("enqueue", p.packages() && (p.partial() || gaps.isEmpty()));
        return out;
    }

    static Object readiness(Files f) {
        boolean absent =
                !f.unavailable().isEmpty() || !f.missing().isEmpty() || !f.stale().isEmpty();
        if (!f.unindexed().isEmpty() && (f.chosen() == 0 || absent && !f.partial()))
            return Map.of(
                    "type",
                    "data",
                    "error",
                    "Minute packages "
                            + f.unindexed()
                            + " have no explicit trading-day row-group index");
        if (!f.unavailable().isEmpty() && !f.partial())
            return Map.of(
                    "type",
                    "package",
                    "error",
                    "Missing/unverified packages="
                            + f.unavailable()
                            + "; fetch the nominal periods explicitly");
        if (absent && !f.partial())
            return Map.of(
                    "type",
                    "package",
                    "error",
                    "Missing="
                            + f.missing()
                            + ", stale/unverified="
                            + f.stale()
                            + "; run sync/check explicitly");
        if (f.chosen() == 0)
            return Map.of("type", "package", "error", "No verified local market data in range");
        return Map.of();
    }

    static Object external(External q) {
        var owners = new TreeMap<String, Integer>();
        var positions = new ArrayList<Integer>();
        for (int i = 0; i < q.packages().size(); i++) positions.add(i);
        positions.sort(Comparator.comparingInt(i -> q.packages().get(i).period().length()));
        for (int i : positions)
            for (var row : q.packages().get(i).rows().entrySet()) {
                if (row.getKey().compareTo(q.start()) >= 0 && row.getKey().compareTo(q.end()) <= 0)
                    owners.put(row.getKey(), row.getValue() > 0 ? i : -1);
            }
        var grouped = new LinkedHashMap<Integer, List<String>>();
        owners.forEach(
                (d, pos) -> {
                    if (pos >= 0) grouped.computeIfAbsent(pos, k -> new ArrayList<>()).add(d);
                });
        return grouped.entrySet().stream()
                .map(e -> Map.of("position", e.getKey(), "days", e.getValue()))
                .toList();
    }
}
