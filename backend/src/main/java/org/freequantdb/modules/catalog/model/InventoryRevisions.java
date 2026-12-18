package org.freequantdb.modules.catalog.model;

import org.freequantdb.interfaces.sdk.ManagementDomain;

import static org.freequantdb.modules.catalog.model.CatalogManifest.require;
import static org.freequantdb.modules.catalog.service.CatalogPresentation.object;
import static org.freequantdb.modules.catalog.service.CatalogPresentation.objects;

import org.springframework.stereotype.Service;

import java.util.*;

/** Allocate immutable torrent identities and decide which edition may be active for a partition. */
@Service
public final class InventoryRevisions implements ManagementDomain {
    private static final Set<String> LOCAL_ATTRIBUTES =
            Set.of("magnet", "torrent", "version", "published_version");
    private static final String CONFLICT = "Conflicting metadata for immutable torrent";

    @Override
    public Set<String> operations() {
        return Set.of(
                "inventory.resolve",
                "inventory.rank",
                "inventory.compare",
                "inventory.select",
                "inventory.stale",
                "inventory.magnet");
    }

    @Override
    public Object handle(String op, Map<String, Object> a) {
        return switch (op) {
            case "inventory.resolve" -> resolve(a);
            case "inventory.rank" -> rank(a);
            case "inventory.compare" ->
                    compare(
                            ((Number) a.get("left")).longValue(),
                            ((Number) a.get("right")).longValue());
            case "inventory.select" -> selection(a);
            case "inventory.stale" -> stale(a);
            case "inventory.magnet" -> {
                require(Boolean.TRUE.equals(a.get("sparse")), "Expected a magnet-only package");
                yield true;
            }
            default -> throw new IllegalArgumentException("Unknown inventory revision operation");
        };
    }

    public static int compare(long a, long b) {
        int versions = Long.compare(Math.abs(a), Math.abs(b));
        return versions != 0 ? versions : Boolean.compare(a < 0, b < 0);
    }

    private static long rank(Map<String, Object> entry) {
        long version = ((Number) entry.get("version")).longValue();
        return Boolean.TRUE.equals(entry.get("sparse")) || entry.get("published_version") != null
                ? -version
                : version;
    }

    private static long published(Map<String, Object> entry) {
        return ((Number)
                        (entry.get("published_version") != null
                                ? entry.get("published_version")
                                : entry.get("version")))
                .longValue();
    }

    private static Object resolve(Map<String, Object> a) {
        var incoming = object(a, "incoming");
        var prior = object(a, "prior");
        boolean sparse = Boolean.TRUE.equals(incoming.get("sparse"));
        long latest = 0;
        for (var other : objects(a, "partition")) {
            long slot = ((Number) other.get("slot")).longValue();
            latest = Math.max(latest, Math.abs(slot));
            if (!sparse
                    && !Objects.equals(incoming.get("id"), other.get("id"))
                    && !Boolean.TRUE.equals(other.get("sparse")))
                require(
                        published(incoming) != published(other),
                        "An immutable catalog version has conflicting hashes");
        }
        var changes = new LinkedHashMap<String, Object>();
        var base = "incoming";
        if (prior.isEmpty()) {
            if (sparse) changes.put("version", Math.addExact(latest, 1));
        } else {
            require(
                    Objects.equals(prior.get("key"), incoming.get("key"))
                            && Objects.equals(prior.get("file"), incoming.get("file")),
                    CONFLICT);
            require(
                    prior.get("size") == null
                            || incoming.get("size") == null
                            || prior.get("size") instanceof Number aSize && incoming.get("size") instanceof Number bSize
                                    && aSize.toString().equals(bSize.toString()),
                    CONFLICT);
            boolean oldSparse = Boolean.TRUE.equals(prior.get("sparse"));
            base = "prior";
            var magnet = prior.get("magnet");
            changes.put(
                    "magnet",
                    magnet instanceof String s && !s.isEmpty() ? magnet : incoming.get("magnet"));
            if (oldSparse && sparse) {
                var size = prior.get("size");
                changes.put(
                        "size",
                        size instanceof Number n && n.longValue() != 0
                                ? size
                                : incoming.get("size"));
            } else if (oldSparse) {
                base = "incoming";
                changes.put("version", prior.get("version"));
                changes.put("published_version", published(incoming));
            } else if (!sparse) {
                var oldRich = new HashMap<>(object(a, "old_rich"));
                var newRich = new HashMap<>(object(a, "new_rich"));
                oldRich.keySet().removeAll(LOCAL_ATTRIBUTES);
                newRich.keySet().removeAll(LOCAL_ATTRIBUTES);
                require(!oldRich.isEmpty() && oldRich.equals(newRich), CONFLICT);
            }
        }
        var merged = new HashMap<>("prior".equals(base) ? prior : incoming);
        merged.putAll(changes);
        return Map.of("base", base, "changes", changes, "slot", rank(merged));
    }

    private record Row(
            int index,
            String dataset,
            String frequency,
            String day,
            long slot,
            String start,
            String end) {}

    private record Key(String dataset, String frequency, String day) {}

    private static final Comparator<Row> EDITIONS =
            Comparator.comparing(Row::day).thenComparing((a, b) -> compare(a.slot(), b.slot()));
    private static final Comparator<Row> CHRONOLOGICAL =
            Comparator.comparing(Row::start)
                    .thenComparing(Row::dataset)
                    .thenComparing(Row::frequency)
                    .thenComparing(Row::day);

    private static Object selection(Map<String, Object> a) {
        boolean latest = Boolean.TRUE.equals(a.get("latest"));
        var rows = objects(a, "entries");
        var selected = new ArrayList<Row>();
        var heads = new HashMap<Key, Row>();
        for (int i = 0; i < rows.size(); i++) {
            var r = rows.get(i);
            var item =
                    new Row(
                            i,
                            (String) r.get("dataset"),
                            (String) r.get("frequency"),
                            (String) r.get("day"),
                            ((Number) r.get("slot")).longValue(),
                            (String) r.get("start"),
                            (String) r.get("end"));
            if (a.get("first") instanceof String first && item.end().compareTo(first) < 0
                    || a.get("last") instanceof String last && item.start().compareTo(last) > 0)
                continue;
            if (!latest) selected.add(item);
            else
                heads.merge(
                        new Key(item.dataset(), item.frequency(), item.day()),
                        item,
                        (left, right) -> compare(left.slot(), right.slot()) > 0 ? left : right);
        }
        if (latest) selected.addAll(heads.values());
        selected.sort(latest ? CHRONOLOGICAL : EDITIONS);
        return selected.stream().map(Row::index).toList();
    }

    public static boolean needsChildDigests(String kind, boolean sparse) {
        return !sparse && !"day".equals(kind);
    }

    public static boolean changed(Map<?, ?> sources, Object day, Object digest) {
        return !sources.containsKey(day) || !Objects.equals(sources.get(day), digest);
    }

    private static boolean stale(Map<String, Object> a) {
        if (!needsChildDigests((String) a.get("kind"), Boolean.TRUE.equals(a.get("sparse"))))
            return false;
        if (Boolean.TRUE.equals(a.get("needs_children"))) return true;
        var sources = object(a, "sources");
        for (var entry : objects(a, "children")) {
            if (!"day".equals(entry.get("kind")) || Boolean.TRUE.equals(entry.get("sparse")))
                continue;
            Object date = entry.get("day");
            if (changed(sources, date, entry.get("digest"))) return true;
        }
        return false;
    }
}
