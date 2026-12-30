package org.freequantdb.modules.query.service;

import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.model.InventoryRevisions;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.stereotype.Service;

import java.util.*;

/** Batch the I/O required to establish which local bytes can supply each published day. */
@Service
public class RangeEvidence {
    private final ObjectMapper mapper;

    public RangeEvidence(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    record Candidate(
            String hash,
            String period,
            String kind,
            boolean sparse,
            String latest,
            String published) {}

    record Inputs(
            String start,
            String end,
            String latest,
            String upper,
            boolean index,
            boolean calendar,
            boolean bounded,
            List<Candidate> candidates) {}

    public record Child(String day, long slot, boolean sparse, String digest) {}

    public record Archive(String hash, String period, Map<String, String> sources) {}

    public record History(List<Child> children, List<Archive> archives) {}

    record Stamp(Long size, Long mtime) {
        boolean matches(Stamp other) {
            return other != null
                    && Objects.equals(size, other.size)
                    && mtime != null
                    && other.mtime != null
                    && org.freequantdb.infrastructure.filesystem.LocalFileEvidence.sameMtime(mtime, other.mtime);
        }
    }

    record File(
            String hash,
            String period,
            boolean sparse,
            Long expected,
            Stamp cached,
            Stamp visible,
            Stamp immutable,
            String published,
            String sha,
            String expectedSha) {}

    record Dates(boolean schema, List<File> files) {}

    @SdkOperation("query.probes")
    public Object queryProbes(Map<String, Object> args) {
        return probes(mapper.convertValue(args, Inputs.class));
    }

    @SdkOperation("query.currentArchives")
    public Object queryCurrentarchives(Map<String, Object> args) {
        return current(mapper.convertValue(args, History.class));
    }

    static Map<String, Object> probes(Inputs input) {
        var stat = new ArrayList<String>();
        var archives = new ArrayList<String>();
        var ranges = new TreeMap<String, String>();
        for (var e : input.candidates()) {
            if (e.latest() != null && !e.latest().equals(e.hash())
                    || e.published() != null && !e.published().equals(e.hash())) continue;
            if (!InventoryRevisions.needsChildDigests(e.kind(), e.sparse())) stat.add(e.hash());
            else {
                archives.add(e.hash());
                var period = CatalogManifest.bounds(e.period());
                ranges.merge(
                        period.start().toString(),
                        period.end().toString(),
                        (a, b) -> a.compareTo(b) > 0 ? a : b);
            }
        }
        // Month/year overlaps share one indexed lookup of child revisions.
        var spans = new ArrayList<List<String>>();
        for (var r : ranges.entrySet()) {
            if (!spans.isEmpty()) {
                var last = spans.get(spans.size() - 1);
                if (r.getKey().compareTo(last.get(1)) <= 0) {
                    if (r.getValue().compareTo(last.get(1)) > 0)
                        spans.set(spans.size() - 1, List.of(last.get(0), r.getValue()));
                    continue;
                }
            }
            spans.add(List.of(r.getKey(), r.getValue()));
        }
        boolean source =
                input.index()
                        && (input.end() == null
                                || RangePlanner.past(
                                        input.start(), input.end(), input.upper(), input.latest())
                                || input.calendar() && !input.bounded());
        return Map.of("stat", stat, "archives", archives, "spans", spans, "source", source);
    }

    public static List<String> current(History input) {
        var latest = new TreeMap<String, Child>();
        for (var child : input.children())
            latest.merge(
                    child.day(),
                    child,
                    (a, b) -> InventoryRevisions.compare(a.slot(), b.slot()) > 0 ? a : b);
        var result = new ArrayList<String>();
        for (var a : input.archives()) {
            var range = CatalogManifest.bounds(a.period());
            boolean stale =
                    latest
                            .subMap(range.start().toString(), true, range.end().toString(), true)
                            .values()
                            .stream()
                            .anyMatch(
                                    c ->
                                            !c.sparse()
                                                    && InventoryRevisions.changed(
                                                            a.sources(), c.day(), c.digest()));
            if (!stale) result.add(a.hash());
        }
        return result;
    }

    static Map<String, Object> dates(Dates input) {
        var trusted = new LinkedHashMap<String, String>();
        var aliases = new LinkedHashMap<String, String>();
        var checksum = new ArrayList<String>();
        var parquet = new ArrayList<String>();
        for (var f : input.files()) {
            if (f.cached() == null
                    || f.cached().size() == null
                    || f.cached().mtime() == null
                    || !f.cached().matches(f.visible())
                    || !f.cached().matches(f.immutable())
                    || f.expected() != null && !f.expected().equals(f.cached().size())) continue;
            boolean exact = f.hash().equals(f.published());
            if (f.published() == null && f.expectedSha() != null) {
                if (f.sha() == null) {
                    checksum.add(f.hash());
                    continue;
                }
                if (f.sha().equals(f.expectedSha())) {
                    aliases.put(f.period(), f.hash());
                    exact = true;
                }
            }
            if (!f.sparse()) trusted.put(f.hash(), "declared");
            else if (exact) trusted.put(f.hash(), "published");
            else if (input.schema()) parquet.add(f.hash());
        }
        return Map.of(
                "trusted", trusted, "aliases", aliases, "checksum", checksum, "parquet", parquet);
    }
}
