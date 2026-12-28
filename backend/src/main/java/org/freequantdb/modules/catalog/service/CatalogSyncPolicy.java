package org.freequantdb.modules.catalog.service;

import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.CatalogManifest;

import static org.freequantdb.modules.catalog.model.CatalogManifest.require;
import static org.freequantdb.modules.catalog.service.CatalogPresentation.object;

import org.springframework.stereotype.Service;

import java.util.*;

/** Merge by local ownership and digest, independent of publisher and transport. */
@Service
public class CatalogSyncPolicy {

    public static void registerIdentity(Set<String> seen, String identity, String path) {
        require(seen.add(identity), "Multiple package paths use one magnet identity: " + path);
    }

    public record MergePlan(Map<String,Object> records, Set<String> added, Set<String> updated,
                            Set<String> candidates) {}
    public record ComponentPlan(Set<String> write, Map<String,Object> records) {}

    @SdkOperation("catalog.resolve")
    public Object catalogResolve(Map<String, Object> a) {
        Object requestedScope = a.get("scope");
        Object requestedDataset = a.get("dataset");
        Object requestedFrequency = a.get("frequency");
        var scopes =
                CatalogPresentation.objects(a, "indexes").stream()
                        .filter(
                                i ->
                                        requestedScope == null
                                                || requestedScope.equals(i.get("scope")))
                        .filter(
                                i -> {
                                    if (requestedDataset == null) return true;
                                    String scope = (String) i.get("scope");
                                    if (requestedDataset.equals(scope)) return true;
                                    if (requestedDataset.equals(i.get("dataset"))) return true;
                                    if (scope == null) return false;
                                    if (requestedFrequency != null) {
                                        return scope.equals(requestedDataset + "/" + requestedFrequency);
                                    }
                                    return scope.startsWith(requestedDataset + "/");
                                })
                        .filter(
                                i -> {
                                    if (requestedFrequency == null) return true;
                                    if (requestedFrequency.equals(i.get("frequency"))) return true;
                                    String scope = (String) i.get("scope");
                                    if (scope == null) return false;
                                    if (requestedDataset != null) {
                                        return scope.equals(requestedDataset + "/" + requestedFrequency);
                                    }
                                    return scope.endsWith("/" + requestedFrequency);
                                })
                        .toList();
        require(!scopes.isEmpty(), "当前目录没有符合条件的数据集，请指定数据集和频率。");
        require(scopes.size() == 1, "目录有多个匹配的数据集，请选择数据集和频率。");
        return scopes.get(0).get("scope");
    }

    @SdkOperation("catalog.range")
    public Object catalogRange(Map<String, Object> a) {
        return range(a);
    }

    /** Track editable default-source root files without overwriting local edits. */
    public ComponentPlan rootFiles(String source, Map<String,String> current,
                                   Map<String,String> remote, Map<String,Object> previous) {
        var records = new TreeMap<String, Object>(previous);
        var write = new TreeSet<String>();
        for (var item : remote.entrySet()) {
            String path = item.getKey();
            String desired = item.getValue(), local = current.get(path);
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
            records.put(path, Map.of("digest", desired, "source", source, "hidden", false));
        }
        return new ComponentPlan(write, records);
    }

    public Map<String,Object> manualRoot(String path, String source, Map<String,Object> previous) {
        require("easytier.json".equals(path) || "labels.json".equals(path), "Invalid local catalog component");
        var records = new TreeMap<String, Object>(previous);
        var record = new TreeMap<String, Object>(Map.of("manual", true, "hidden", false));
        if (source != null) record.put("refresh_source", source);
        records.put(path, record);
        return records;
    }

    public Map<String, Object> labels(List<Map<String,Object>> indexes, Map<String,Object> defaults) {
        var flat = CatalogManifest.normalizeLabels(defaults);
        var result = new TreeMap<String, Object>();
        if (flat.isEmpty()) return result;
        for (var index : indexes) {
            String scope = (String) index.get("scope");
            if (scope == null) continue;
            var translated = CatalogManifest.resolvePathLabels(scope, flat);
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
                            .map(key -> CatalogManifest.bounds(key).end().toString())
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

    public MergePlan merge(String source, Map<String,String> available,
                           Map<String,String> remote, Map<String,Object> recorded) {
        var records = new TreeMap<String, Object>();
        for (var e : recorded.entrySet()) {
            var record = new LinkedHashMap<>(object(recorded, e.getKey()));
            record.put("hidden", available.get(e.getKey()) == null);
            records.put(e.getKey(), record);
        }
        var added = new TreeSet<String>();
        var updated = new TreeSet<String>();
        var candidates = new TreeSet<String>();
        for (var e : remote.entrySet()) {
            String p = e.getKey();
            var current = available.get(p);
            var record = object(records, p);
            if (Boolean.TRUE.equals(record.get("hidden"))) continue;
            if (!p.endsWith("/index.json") && p.endsWith(".parquet.json")) {
                var parent = CatalogManifest.scopeOfPackage(p) + "/index.json";
                if (Boolean.TRUE.equals(object(records, parent).get("hidden"))) continue;
            }
            if (current != null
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
            // Identical indexes may describe complementary periods. Never let a second
            // publisher replace the first publisher's descriptor or take its ownership.
            if (!matches && record.get("source") instanceof String owner && !owner.equals(source))
                throw new IllegalArgumentException("Catalog source conflict: " + p);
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
        return new MergePlan(records, added, updated, candidates);
    }
}
