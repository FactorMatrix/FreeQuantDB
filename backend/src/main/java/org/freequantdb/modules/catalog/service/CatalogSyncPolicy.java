package org.freequantdb.modules.catalog.service;

import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.catalog.model.CatalogManifest;

import static org.freequantdb.modules.catalog.model.CatalogManifest.require;
import static org.freequantdb.modules.catalog.service.CatalogPresentation.object;

import org.springframework.stereotype.Service;

import java.util.*;

/** Decide which advertised versions an official feed or an independent mirror may change. */
@Service
public class CatalogSyncPolicy implements ManagementDomain {
    public Set<String> operations() {
        return Set.of(
                "catalog.merge",
                "catalog.root_files",
                "catalog.manual_root",
                "catalog.retire",
                "catalog.labels",
                "catalog.identities",
                "catalog.resolve",
                "catalog.range");
    }

    public Object handle(String op, Map<String, Object> a) {
        return switch (op) {
            case "catalog.merge" -> merge(a);
            case "catalog.root_files" -> rootFiles(a);
            case "catalog.manual_root" -> manualRoot(a);
            case "catalog.retire" -> retire(a);
            case "catalog.labels" -> labels(a);
            case "catalog.identities" -> {
                var seen = new HashSet<>();
                for (var p : CatalogPresentation.objects(a, "packages"))
                    require(
                            seen.add(p.get("id")),
                            "Multiple package paths use one magnet identity: " + p.get("path"));
                yield true;
            }
            case "catalog.resolve" -> {
                var scopes =
                        CatalogPresentation.objects(a, "indexes").stream()
                                .filter(
                                        i ->
                                                a.get("dataset") == null
                                                        || a.get("dataset")
                                                                .equals(i.get("dataset")))
                                .filter(
                                        i ->
                                                a.get("frequency") == null
                                                        || a.get("frequency")
                                                                .equals(i.get("frequency")))
                                .toList();
                require(!scopes.isEmpty(), "当前目录没有符合条件的数据集，请指定数据集和频率。");
                require(scopes.size() == 1, "目录有多个匹配的数据集，请选择数据集和频率。");
                yield scopes.get(0).get("scope");
            }
            case "catalog.range" -> range(a);
            default ->
                    throw new IllegalArgumentException("Unknown catalog synchronization operation");
        };
    }

    /** Track editable default-source root files without overwriting local edits. */
    private static Object rootFiles(Map<String, Object> args) {
        var current = object(args, "current");
        var remote = object(args, "remote");
        var previous = object(args, "records");
        var records = new TreeMap<String, Object>(previous);
        var write = new TreeSet<String>();
        for (var item : remote.entrySet()) {
            String path = item.getKey();
            Object desired = item.getValue(), local = current.get(path);
            var record = object(previous, path);
            if (Boolean.TRUE.equals(record.get("manual"))) continue;
            if (desired == null) {
                if ("labels.json".equals(path) && local != null && Objects.equals(local, record.get("digest"))) {
                    write.add(path);
                    records.remove(path);
                }
                continue;
            }
            if (local != null && !Objects.equals(local, desired)
                    && (record.isEmpty() || !Objects.equals(local, record.get("digest")))) continue;
            if (!Objects.equals(local, desired)) write.add(path);
            records.put(path, Map.of("digest", desired, "source", args.get("source"), "hidden", false));
        }
        return Map.of("write", write, "records", records);
    }

    private static Object manualRoot(Map<String, Object> args) {
        Object path = args.get("path");
        require("easytier.json".equals(path) || "labels.json".equals(path), "Invalid local catalog component");
        var records = new TreeMap<String, Object>(object(args, "records"));
        var record = new TreeMap<String, Object>(Map.of("manual", true, "hidden", false));
        if (args.get("source") instanceof String source) record.put("refresh_source", source);
        records.put((String) path, record);
        return records;
    }

    private static Map<String, Object> labels(Map<String, Object> a) {
        var defaults = object(a, "defaults");
        var result = new TreeMap<String, Object>();
        for (var index : CatalogPresentation.objects(a, "indexes")) {
            var translated = new TreeMap<String, Object>();
            for (var level : defaults.keySet()) {
                var label = object(defaults, level).get(index.get(level));
                if (label != null) translated.put(level, label);
            }
            if (!translated.isEmpty()) result.put((String) index.get("path"), translated);
        }
        return result;
    }

    static Map<String, Object> range(Map<String, Object> a) {
        var index = object(a, "index");
        var provided = object(index, "provided_range");
        String latest = (String) provided.get("end_date");
        if (latest == null)
            latest =
                    object(index, "period_states").keySet().stream()
                            .max(String::compareTo)
                            .orElse("");
        String start = (String) a.get("start"), end = (String) a.get("end");
        String target = CatalogPresentation.max(start, end);
        String low = start == null ? null : start.replace("-", ""),
                high = end == null ? null : end.replace("-", "");
        var selected = new ArrayList<String>();
        var outside = new ArrayList<List<String>>();
        for (Object raw : (List<?>) a.get("paths")) {
            String path = (String) raw;
            String period = path.substring(path.lastIndexOf('/') + 1, path.length() - 13);
            boolean before =
                    low != null
                            && period.compareTo(
                                            low.substring(
                                                    0, Math.min(period.length(), low.length())))
                                    < 0;
            boolean after =
                    high != null
                            && period.compareTo(
                                            high.substring(
                                                    0, Math.min(period.length(), high.length())))
                                    > 0;
            if (!before && !after) selected.add(path);
            else if (provided.isEmpty() && target != null && latest.compareTo(target) < 0)
                outside.add(List.of(CatalogManifest.bounds(period).end().toString(), path));
        }
        outside.sort(
                Comparator.<List<String>, String>comparing(p -> p.get(0))
                        .thenComparing(p -> p.get(1))
                        .reversed());
        return Map.of(
                "paths",
                selected,
                "outside",
                outside,
                "latest",
                latest,
                "target",
                target == null ? "" : target);
    }

    private static Object merge(Map<String, Object> args) {
        var remote = object(args, "remote");
        var available = object(args, "current");
        var recorded = object(args, "records");
        var records = new TreeMap<String, Object>();
        for (var e : recorded.entrySet()) {
            var record = new LinkedHashMap<>(object(recorded, e.getKey()));
            record.put("hidden", available.get(e.getKey()) == null);
            records.put(e.getKey(), record);
        }
        boolean official = Boolean.TRUE.equals(args.get("official"));
        var source = args.get("source");
        var added = new TreeSet<String>();
        var updated = new TreeSet<String>();
        var candidates = new TreeSet<String>();
        for (var e : remote.entrySet()) {
            String p = e.getKey();
            var current = available.get(p);
            var record = object(records, p);
            if (Boolean.TRUE.equals(record.get("hidden"))) continue;
            if (!p.endsWith("/index.json")) {
                var parent =
                        String.join("/", Arrays.copyOfRange(p.split("/"), 0, 4)) + "/index.json";
                if (Boolean.TRUE.equals(object(records, parent).get("hidden"))) continue;
            }
            if (!official
                    && current != null
                    && (record.isEmpty() || !current.equals(record.get("digest")))) {
                if (record.isEmpty()) {
                    var protectedLocal = new HashMap<String, Object>();
                    protectedLocal.put("digest", null);
                    protectedLocal.put("hidden", false);
                    records.put(p, protectedLocal);
                }
                continue;
            }
            boolean matches = Objects.equals(current, e.getValue());
            if (!matches) (current == null ? added : updated).add(p);
            var owner = matches ? record.get("source") : null;
            var updatedRecord = new HashMap<String, Object>(Map.of(
                    "digest", e.getValue(), "hidden", false, "source", owner == null ? source : owner));
            if (owner != null && record.containsKey("catalog_labels"))
                updatedRecord.put("catalog_labels", record.get("catalog_labels"));
            records.put(p, updatedRecord);
        }
        for (var p : records.keySet()) {
            var record = object(records, p);
            if (!remote.containsKey(p)
                    && Objects.equals(source, record.get("source"))
                    && available.get(p) != null
                    && available.get(p).equals(record.get("digest"))) candidates.add(p);
        }
        return Map.of(
                "records", records, "added", added, "updated", updated, "candidates", candidates);
    }

    private static Object retire(Map<String, Object> args) {
        var candidates = new HashSet<>((List<?>) args.get("candidates"));
        var removed = new TreeSet<String>();
        boolean official = Boolean.TRUE.equals(args.get("official"));
        for (var e : CatalogPresentation.objects(args, "evidence")) {
            if (official) {
                var bounds = object(e, "bounds");
                var published = object(e, "published");
                if (bounds.isEmpty() || published.isEmpty()) continue;
                if (((String) published.get("end_date"))
                                        .compareTo((String) bounds.get("start_date"))
                                >= 0
                        && ((String) published.get("start_date"))
                                        .compareTo((String) bounds.get("end_date"))
                                <= 0) continue;
            }
            if (e.get("children") instanceof List<?> children && !candidates.containsAll(children))
                continue;
            removed.add((String) e.get("path"));
        }
        return removed;
    }
}
