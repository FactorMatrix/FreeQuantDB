package org.freequantdb.modules.query.service;

import org.freequantdb.modules.catalog.model.CatalogManifest;
import java.util.concurrent.CompletableFuture;

import org.freequantdb.modules.market.service.MarketDefinitions;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.catalog.service.ScopeBounds;
import org.freequantdb.modules.query.model.MarketContract;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.api.InventoryReadApi;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** Resolve the SDK's download and read window locally, from catalog declarations and verified package identities. */
@Service
public class LocalRangePlan {
    private final LocalCatalogFiles catalog;
    private final InventoryReadApi inventory;
    private final DatasetRegistryApi registry;
    private final MarketDefinitions definitions;
    private final MarketReadService parquet;
    private final AsyncOperations jobs;
    private final ObjectMapper mapper;

    public LocalRangePlan(LocalCatalogFiles catalog, InventoryReadApi inventory, DatasetRegistryApi registry,
                          MarketDefinitions definitions, MarketReadService parquet, AsyncOperations jobs,
                          ObjectMapper mapper) {
        this.catalog = catalog;
        this.inventory = inventory;
        this.registry = registry;
        this.definitions = definitions;
        this.parquet = parquet;
        this.jobs = jobs;
        this.mapper = mapper;
    }

    @SdkOperation("query.range_local")
    public CompletableFuture<Map<String,Object>> rangeLocal(Map<String, Object> args) {
        return jobs.submit(() -> {
            try {
                return plan(args);
            }
            catch (IOException error) { throw new UncheckedIOException(error.getMessage(), error); }
        });
    }

    public sealed interface TransferPlan permits Refresh, Ready {}
    public record Refresh(String source) implements TransferPlan {}
    public record Ready(Map<String,Object> plan, List<Map<String,Object>> packages, String status)
            implements TransferPlan {}

    @SuppressWarnings("unchecked")
    public TransferPlan transferPlan(Map<String,Object> args) throws IOException {
        if (!(args.getOrDefault("require_complete", false) instanceof Boolean strict))
            throw new IllegalArgumentException("require_complete must be boolean");
        var plan = plan(args);
        boolean refreshed = Boolean.TRUE.equals(args.get("refreshed"));
        if (refreshed) plan.put("needs_latest",false);
        var policy = ReadPolicy.fromPlan(plan,!strict,true);
        if (!refreshed && Boolean.TRUE.equals(policy.get("refresh")))
            return new Refresh((String)plan.get("refresh_source"));
        var packages = (List<Map<String,Object>>)plan.get("missing_packages");
        List<Map<String,Object>> items = Boolean.TRUE.equals(policy.get("enqueue")) ? packages : List.of();
        plan.put("missing_packages",packages.stream().map(pkg -> pkg.get("path")).toList());
        return new Ready(plan,items,items.isEmpty() ? (String)policy.get("status") : "queued");
    }

    public record Contract(Map<String, String> fields, String timezone, Set<String> calendar) {}
    record Candidate(VerifiedMarketRead.Entry entry, RangeEvidence.Stamp cached) {}
    record Observed(Map<String, Set<String>> dates, Map<String, String> trusted, Map<String, String> aliases, List<String> unindexed) {}

    @SuppressWarnings("unchecked")
    Map<String, Object> plan(Map<String, Object> args) throws IOException {
        Path root = Path.of((String) args.get("root")).toRealPath();
        var bounds = ScopeBounds.resolve(args);
        String scope = CatalogManifest.requireScope(args);
        Object stamp = LocalCatalogFiles.stamp(root);
        var database = LocalFileEvidence.checked(root, ".state/state/index.sqlite3");
        String marketVariant = null;
        var schema = (Map<String, Object>) registry.registryDataset(Map.of("path", database.toString(), "id", scope));
        if (schema == null) {
            int slash = scope.lastIndexOf('/');
            if (slash > 0 && slash < scope.length() - 1) {
                String parent = scope.substring(0, slash);
                String leaf = scope.substring(slash + 1);
                var candidate = (Map<String, Object>) registry.registryDataset(Map.of("path", database.toString(), "id", parent));
                if (candidate != null && candidate.get("frequencies") instanceof List<?> freqs && freqs.contains(leaf)) {
                    schema = candidate;
                    marketVariant = leaf;
                }
            }
        } else if (schema.get("frequencies") instanceof List<?> freqs && freqs.size() == 1) {
            marketVariant = String.valueOf(freqs.get(0));
        }
        String startTimeStr = text(args.get("startTime")), endTimeStr = text(args.get("endTime"));
        boolean pureTimeQuery = bounds.first() == null && bounds.last() == null
                && (startTimeStr != null || endTimeStr != null);
        if (pureTimeQuery) {
            var indexPreview = catalog.declaration(root, scope);
            String tz = schema != null ? text(schema.get("timezone"))
                    : indexPreview != null ? text(indexPreview.get("archive_timezone")) : null;
            var startOffset = startTimeStr == null ? null : java.time.OffsetDateTime.parse(startTimeStr);
            var endOffset = endTimeStr == null ? null : java.time.OffsetDateTime.parse(endTimeStr);
            var zone = tz != null ? java.time.ZoneId.of(tz)
                    : (startOffset != null ? startOffset.getOffset() : endOffset.getOffset());
            String startCal = startOffset == null ? null : startOffset.atZoneSameInstant(zone).toLocalDate().toString();
            String endCal = endOffset == null ? null : endOffset.atZoneSameInstant(zone).toLocalDate().toString();
            var neighbors = catalog.neighborArchiveDays(root, scope, (String) args.get("primary"), startCal, endCal);
            String scanFirst = startCal == null ? null : neighbors.getOrDefault("prev", startCal);
            String scanLast = endCal == null ? null : neighbors.getOrDefault("next", endCal);
            bounds = new ScopeBounds.Bounds(scanFirst, scanLast);
        }
        var query = new HashMap<String, Object>();
        query.put("start", bounds.first()); query.put("end", bounds.last());
        var range = catalog.range(root, scope, (String) args.get("primary"), query);
        var index = (Map<String, Object>) range.get(0);
        var descriptors = (List<Map<String, Object>>) range.get(1);
        var byPeriod = new LinkedHashMap<String, Map<String, Object>>();
        var packs = new ArrayList<RangePlanner.Package>();
        for (var p : descriptors) {
            String period = (String) p.get("period");
            byPeriod.put(period, p);
            var sources = new LinkedHashMap<String,String>();
            if (p.get("rollup") instanceof Map<?, ?> rollup && rollup.get("inputs") instanceof List<?> inputs) {
                for (var input : inputs) {
                    var child = (Map<?, ?>) input;
                    sources.put((String) child.get("period"), (String) child.get("info_hash"));
                }
            }
            var counts = new LinkedHashMap<String,Long>();
            ((Map<String, Number>) p.get("daily_rows")).forEach((day, n) -> counts.put(day, n.longValue()));
            packs.add(new RangePlanner.Package(period, text(p.get("info_hash")), ((Number) p.get("size_bytes")).longValue(), counts, sources));
        }
        var contract = marketVariant == null ? null : contract(schema, marketVariant, index);
        Set<String> calendar = contract == null ? Set.of() : contract.calendar;
        var provided = index == null ? Map.<String,Object>of() : (Map<String,Object>) index.getOrDefault("provided_range", Map.of());
        String lower = (String) provided.get("start_date"), upper = (String) provided.get("end_date"), latest = (String) range.get(2);
        final var effectiveBounds = bounds;
        var state = inventory.marketInventoryByScope(database, scope, effectiveBounds.first(), effectiveBounds.last());
        var releases = new LinkedHashMap<String,RangePlanner.Release>();
        var published = new HashMap<String,String>();
        for (var row : state.published()) {
            var entry = entry(row);
            String id = entry.storageId();
            if (id == null) continue;
            releases.put(id, release(entry, effectiveBounds));
            published.put(entry.period(), id);
        }
        var candidates = new ArrayList<RangeEvidence.Candidate>();
        var active = new LinkedHashMap<String,Candidate>();
        for (var row : state.active()) {
            var e = entry(row.get("body"));
            String h = e.storageId();
            if (h == null) continue;
            var pack = byPeriod.getOrDefault(e.period(), Map.of());
            active.put(h, new Candidate(e, new RangeEvidence.Stamp(number(row.get("size")), number(row.get("mtime_ns")))));
            releases.computeIfAbsent(h, k -> release(e, effectiveBounds));
            candidates.add(new RangeEvidence.Candidate(h, e.period(), e.period_kind(), e.sparse(), published.get(e.period()), text(pack.get("info_hash"))));
        }
        var probes = RangeEvidence.probes(new RangeEvidence.Inputs(bounds.first(), bounds.last(), latest, upper, index != null,
                !calendar.isEmpty(), !provided.isEmpty(), candidates));
        var files = new ArrayList<>((List<String>) probes.get("stat"));
        var archives = ((List<String>) probes.get("archives")).stream().map(h -> {
            var e = active.get(h).entry;
            return new RangeEvidence.Archive(h, e.period(), e.daily_sources());
        }).toList();
        if (!archives.isEmpty()) {
            var children = state.children().stream().map(c -> mapper.convertValue(c, RangeEvidence.Child.class)).toList();
            files.addAll(RangeEvidence.current(new RangeEvidence.History(children, archives)));
        }
        var observed = observe(root, marketVariant, contract, bounds, files, active, byPeriod);
        var source = Boolean.TRUE.equals(probes.get("source")) ? catalog.source(root, LocalCatalogFiles.indexPath(scope)) : null;
        if (!Objects.equals(stamp, LocalCatalogFiles.stamp(root))) throw new IllegalArgumentException("磁力目录正在更新，请稍后刷新。");
        Set<String> empty = index == null ? Set.of() : CatalogManifest.emptyDays((Map<String,Object>) index.getOrDefault("period_states", Map.of()), bounds.first(), bounds.last());
        var result = RangePlanner.plan(new RangePlanner.Range(bounds.first(), bounds.last(), lower, upper, latest, index != null,
                source != null, calendar, empty, packs, observed.dates, observed.trusted, observed.aliases, List.copyOf(releases.values())));
        if (!observed.unindexed.isEmpty()) result.put("unindexed",observed.unindexed);
        var periods = (List<String>) result.remove("periods");
        result.put("missing_packages", periods.stream().map(byPeriod::get).toList());
        result.put("scope", scope); result.put("refresh_source", source);
        return result;
    }

    private VerifiedMarketRead.Entry entry(Object value) { return mapper.convertValue(value, VerifiedMarketRead.Entry.class); }
    private static Long number(Object v) { return v instanceof Number n ? n.longValue() : null; }
    private static String text(Object v) { return v instanceof String s && !s.isEmpty() ? s : null; }

    private static RangePlanner.Release release(VerifiedMarketRead.Entry e, ScopeBounds.Bounds bounds) {
        var days = new TreeSet<String>();
        var digests = new LinkedHashMap<String,String>();
        for (var d : e.trading_days()) if (within(d, bounds)) days.add(d);
        e.daily_sources().forEach((d, h) -> { if (within(d, bounds)) digests.put(d, h); });
        return new RangePlanner.Release(e.storageId(), e.period(), days, digests);
    }

    private static boolean within(String day, ScopeBounds.Bounds limits) {
        return (limits.first() == null || day.compareTo(limits.first()) >= 0) && (limits.last() == null || day.compareTo(limits.last()) <= 0);
    }

    public @SuppressWarnings("unchecked")
    Contract contract(Map<String,Object> schema, String frequency, Map<String,Object> index) {
        if (schema == null || frequency == null || !(schema.get("frequencies") instanceof List<?> freqs) || !freqs.contains(frequency)) return null;
        var declared = (Map<String,String>) schema.get("fields");
        String[] parts = ((String) schema.get("id")).split("/", -1);
        String asset = parts.length > 1 ? parts[1] : parts[0];
        var perFreq = (Map<String,Map<String,String>>) schema.getOrDefault("frequency_fields", Map.of());
        var fields = perFreq.get(frequency);
        if (fields == null || fields.isEmpty()) {
            fields = "1d".equals(frequency) && declared != null && !declared.isEmpty() ? declared : null;
        }
        var variants = definitions.contractVariants(frequency, asset);
        if (fields == null) fields = variants.get(0);
        for (var variant : variants) {
            if (variant.equals(fields)) { fields = variant; break; }
        }
        if (index != null) {
            var published = (List<String>) index.get("fields");
            var alternatives = variants.stream().map(v -> List.copyOf(v.keySet())).toList();
            var shape = MarketContract.catalogShape(new MarketContract.Catalog((String) index.get("kind"),
                    frequency, true, false, List.of((String) index.get("instrument_column"), (String) index.get("time_column")),
                    List.of("instrument", "1d".equals(frequency) ? "trading_date" : "datetime"),
                    published, List.copyOf(fields.keySet()), alternatives));
            if ("descriptor".equals(shape)) return null;
            if ("variant".equals(shape)) fields = variants.get(alternatives.indexOf(published));
        }
        var calendars = (Map<String,List<String>>) schema.getOrDefault("calendars", Map.of());
        return new Contract(fields, (String) schema.get("timezone"), new TreeSet<>(calendars.getOrDefault(frequency, List.of())));
    }

    @SuppressWarnings("unchecked")
    Observed observe(Path root, String frequency, Contract contract, ScopeBounds.Bounds bounds, List<String> files,
                             Map<String,Candidate> active, Map<String,Map<String,Object>> packages) throws IOException {
        var dates = new LinkedHashMap<String,Set<String>>();
        var trusted = new LinkedHashMap<String,String>();
        var aliases = new LinkedHashMap<String,String>();
        var unindexed = new ArrayList<String>();
        for (String hash : files) {
            var candidate = active.get(hash);
            var e = candidate.entry;
            var published = packages.getOrDefault(e.period(), Map.of());
            try {
                var visible = LocalFileEvidence.readable(root, e.file());
                var path = LocalFileEvidence.readable(root, ".state/history/" + hash + "/" + Path.of(e.file()).getFileName());
                String sha = text(e.sha256());
                var file = new RangeEvidence.File(hash, e.period(), e.sparse(), e.size(), candidate.cached, stamp(visible), stamp(path),
                        text(published.get("info_hash")), sha, text(published.get("sha256")));
                var policy = RangeEvidence.dates(new RangeEvidence.Dates(contract != null, List.of(file)));
                if (!((List<?>) policy.get("checksum")).isEmpty()) {
                    sha = HexFormat.of().formatHex(FileOperations.digest(path));
                    file = new RangeEvidence.File(hash, e.period(), e.sparse(), e.size(), candidate.cached, stamp(visible), stamp(path),
                            file.published(), sha, file.expectedSha());
                    policy = RangeEvidence.dates(new RangeEvidence.Dates(contract != null, List.of(file)));
                }
                trusted.putAll((Map<String,String>) policy.get("trusted"));
                aliases.putAll((Map<String,String>) policy.get("aliases"));
                if (!((List<?>) policy.get("parquet")).isEmpty()) {
                    var descriptor = Objects.equals(text(published.get("info_hash")), e.info_hash())
                            && org.freequantdb.modules.catalog.model.ArchiveRowIndex.hasExplicitRowOrder(published)
                            ? published : null;
                    var result = parquet.groups(new MarketReadService.GroupsRequest(path.toString(), contract.fields, contract.timezone, frequency,
                            e.start_date(), e.end_date(), bounds.first() == null ? e.start_date() : bounds.first(),
                            bounds.last() == null ? e.end_date() : bounds.last(), descriptor));
                    if (Boolean.TRUE.equals(result.get("unindexed"))) {
                        unindexed.add(e.period());
                        continue;
                    }
                    var observed = (Map<String,?>) result.getOrDefault("groups", Map.of());
                    if (candidate.cached.equals(stamp(path)) && candidate.cached.equals(stamp(visible))) dates.put(hash, observed.keySet());
                }
            } catch (NoSuchFileException missing) { /* Missing local files are left for the download plan. */ }
        }
        return new Observed(dates, trusted, aliases, List.copyOf(unindexed));
    }

    private static RangeEvidence.Stamp stamp(Path path) throws IOException {
        var attrs = Files.readAttributes(path, BasicFileAttributes.class);
        return new RangeEvidence.Stamp(attrs.size(), attrs.lastModifiedTime().to(TimeUnit.NANOSECONDS));
    }
}
