package org.freequantdb.modules.query.service;

import org.freequantdb.modules.catalog.model.ArchiveRowIndex;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.model.InventoryRevisions;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.api.InventoryReadApi;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** Read from one inventory snapshot and verify selected immutable files through completion. */
@Service
public class VerifiedMarketRead {
    private final InventoryReadApi inventory;
    private final MarketReadService parquet;
    private final LocalCatalogFiles catalog;
    private final ObjectMapper mapper;

    public VerifiedMarketRead(InventoryReadApi inventory, MarketReadService parquet,
                              LocalCatalogFiles catalog, ObjectMapper mapper) {
        this.inventory = inventory;
        this.parquet = parquet;
        this.catalog = catalog;
        this.mapper = mapper;
    }

    record Request(String root, String scope, String dataset, String frequency, String first, String last,
                   Map<String, String> fields, String timezone, List<String> selected, List<String> symbols,
                   boolean all, boolean partial, Long startTime, Long endTime, Long limit, long offset,
                   String output, List<String> calendar, List<String> publishedDays, Map<String, String> pins,
                   Set<String> contractHashes, String source, boolean synthetic,
                   Map<String, Map<String, Map<String, Object>>> instruments,
                   Map<String, Map<String, Object>> packageDescriptors) {
        Request(String root, String scope, String dataset, String frequency, String first, String last,
                Map<String, String> fields, String timezone, List<String> selected, List<String> symbols,
                boolean all, boolean partial, Long startTime, Long endTime, Long limit, long offset,
                String output, List<String> calendar, List<String> publishedDays, Map<String, String> pins,
                Set<String> contractHashes, String source, boolean synthetic,
                Map<String, Map<String, Map<String, Object>>> instruments) {
            this(root, scope, dataset, frequency, first, last, fields, timezone, selected, symbols, all, partial,
                    startTime, endTime, limit, offset, output, calendar, publishedDays, pins, contractHashes,
                    source, synthetic, instruments, Map.of());
        }
        boolean includes(String day) { return first.compareTo(day) <= 0 && day.compareTo(last) <= 0; }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record Entry(String info_hash, String local_hash, String period, String period_kind, String file, String schema_hash, Long size, String sha256,
                 int schema_version, long version, String start_date, String end_date, List<String> trading_days,
                 Map<String, String> daily_sources, Map<String, List<Integer>> day_groups) {
        boolean sparse() { return schema_version == 2; }
        String storageId() { return info_hash != null && !info_hash.isBlank() ? info_hash : local_hash; }
    }

    record Local(Entry entry, Long size, Long modified) {
        boolean matches(Path path) throws IOException {
            if (path == null || size == null || modified == null) return false;
            try {
                var stamp = Files.readAttributes(path, BasicFileAttributes.class);
                return stamp.isRegularFile() && stamp.size() == size
                        && LocalFileEvidence.sameMtime(stamp.lastModifiedTime().to(TimeUnit.NANOSECONDS), modified);
            } catch (NoSuchFileException missing) { return false; }
        }
    }
    record Supply(Local local, Path path, Map<String, List<Integer>> groups,
                  Map<String, List<ArchiveRowIndex.GroupSlice>> slices, String rowOrder) {
        Supply(Local local, Path path, Map<String, List<Integer>> groups) {
            this(local, path, groups, null, null);
        }
    }

    @SuppressWarnings("unchecked")
    Map<String, Object> read(Request in, Boolean csv) throws IOException {
        return read(in, csv, 0);
    }

    Map<String, Object> records(Request in, int limit) throws IOException {
        if (limit < 1 || limit > 5000) throw new IllegalArgumentException("Invalid row limit");
        return read(in, false, limit);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> read(Request in, Boolean csv, int recordLimit) throws IOException {
        QuerySelection.checkBounds(in.first, in.last);
        if (!in.all && in.symbols.isEmpty()) throw new IllegalArgumentException("At least one instrument is required");
        var wanted = new TreeSet<String>();
        if (in.publishedDays != null) {
            in.publishedDays.stream().filter(in::includes).forEach(wanted::add);
            if (wanted.isEmpty()) return Map.of("empty", true, "metadata",
                    Map.of("selected_sources", Map.of(), "missing", List.of(), "stale", List.of(), "unavailable_packages", List.of()));
        }
        var root = Path.of(in.root).toRealPath();
        String scope = in.scope != null && !in.scope.isBlank()
                ? in.scope
                : (in.frequency == null || in.frequency.isEmpty() ? in.dataset : in.dataset + "/" + in.frequency);
        var state = inventory.marketInventoryByScope(LocalFileEvidence.checked(root, ".state/state/index.sqlite3"),
                scope, in.first, in.last);
        var published = state.published().stream().map(e -> mapper.convertValue(e, Entry.class)).toList();
        var latest = new HashMap<String, String>();
        var daily = new HashMap<String, String>();
        for (var entry : published) {
            latest.put(entry.period, entry.info_hash);
            for (String day : entry.trading_days) {
                if (!in.includes(day)) continue;
                if (in.publishedDays == null) wanted.add(day);
                if ("day".equals(entry.period_kind)) daily.put(day, entry.daily_sources.get(day));
            }
        }
        if (in.publishedDays == null) in.calendar.stream().filter(in::includes).forEach(wanted::add);
        var children = new TreeMap<String, RangeEvidence.Child>();
        for (var row : state.children()) {
            var child = mapper.convertValue(row, RangeEvidence.Child.class);
            children.merge(child.day(), child, (a, b) -> InventoryRevisions.compare(a.slot(), b.slot()) > 0 ? a : b);
        }
        var unpinned = new TreeSet<>(wanted);
        unpinned.removeAll(in.pins.keySet());
        var pins = new HashSet<>(in.pins.values());
        var supplies = new HashMap<String, Supply>();
        var sources = new ArrayList<LocalSources.Source>();
        var unindexed = new ArrayList<String>();
        for (var row : state.active()) {
            var entry = mapper.convertValue(row.get("body"), Entry.class);
            var local = new Local(entry, number(row.get("size")), number(row.get("mtime_ns")));
            Supply supply = null;
            if (latest.getOrDefault(entry.period, entry.info_hash).equals(entry.info_hash)
                    && requested(entry, in, unpinned, pins) && !stale(entry, children))
                supply = inspect(root, local, in, unindexed);
            var available = new ArrayList<String>();
            if (supply != null) {
                supplies.put(entry.info_hash, supply);
                var days = entry.sparse() ? supply.groups.keySet() : entry.trading_days;
                for (var day : days) {
                    if (in.includes(day) && (in.publishedDays == null || wanted.contains(day))) {
                        available.add(day);
                        if (in.publishedDays == null) wanted.add(day);
                    }
                }
                if (!available.isEmpty() && entry.schema_hash != null && !entry.schema_hash.isEmpty()
                        && !in.contractHashes.contains(entry.schema_hash))
                    throw new IllegalArgumentException("Dataset contract changed; stored content cannot be silently reinterpreted");
            }
            sources.add(new LocalSources.Source(entry.info_hash, entry.period, entry.sparse(), entry.version,
                    entry.start_date, entry.end_date, supply != null && entry.sparse(), available,
                    entry.trading_days.stream().filter(in::includes).toList(), entry.daily_sources));
        }

        var result = (Map<String, Object>) LocalSources.choose(new LocalSources.Query(List.copyOf(wanted), in.pins, daily, sources));
        if (result.containsKey("conflict"))
            return Map.of("type", "data", "error", "Conflicting content versions for trading day "
                    + result.get("conflict") + "; rebuild affected packages");
        var chosen = (Map<String, String>) result.get("chosen");
        var missing = (List<String>) result.get("missing");
        var stale = (List<String>) result.get("stale");
        var unavailable = unavailable(in, published, supplies, chosen.keySet());
        var readiness = (Map<String, Object>) ReadPolicy.readiness(
                new ReadPolicy.Files(in.partial, chosen.size(), unindexed, unavailable, missing, stale));
        if (!readiness.isEmpty()) return readiness;
        var days = new ArrayList<MarketReadService.TradingDay>();
        boolean sparse = false;
        String rowOrderBasis = null;
        for (var pair : chosen.entrySet()) {
            var supply = supplies.get(pair.getValue());
            var entry = supply.local.entry;
            var date = pair.getKey();
            sparse |= entry.sparse();
            if (supply.rowOrder != null) rowOrderBasis = supply.rowOrder;
            var daySlices = supply.slices == null ? null : supply.slices.get(date);
            days.add(new MarketReadService.TradingDay(date, supply.path.toString(), entry.file,
                    supply.groups.get(date), entry.sparse(), in.instruments.getOrDefault(date, Map.of()),
                    daySlices));
        }
        var scanned = parquet.read(new MarketReadService.ReadRequest(days, in.frequency, in.fields, in.timezone,
                in.selected, in.symbols, in.all, in.partial, in.startTime, in.endTime, in.limit, in.offset, in.output), csv, recordLimit);
        for (var hash : new HashSet<>(chosen.values())) {
            var supply = supplies.get(hash);
            if (!supply.local.matches(supply.path)) return Map.of("type", "data", "error", "Market file changed while reading: " + supply.path);
        }
        var metadata = new LinkedHashMap<>((Map<String, Object>) scanned.get("metadata"));
        metadata.put("format_version", 2);
        metadata.put("synthetic", sparse ? null : in.synthetic);
        metadata.put("source", sparse ? null : in.source);
        metadata.put("timezone", in.timezone);
        String basis = rowOrderBasis != null
                ? "inclusive archive_date via " + rowOrderBasis + " row order"
                : sparse && "1d".equals(in.frequency)
                        ? "observed Parquet trading_date"
                        : "inclusive trading_date via verified row-group index";
        metadata.put("date_basis", basis);
        metadata.put("missing", missing);
        metadata.put("stale", stale);
        metadata.put("unavailable_packages", unavailable);
        metadata.put("coverage", in.calendar.isEmpty() ? "pending_calendar" : "calendar_known");
        metadata.put("page_has_more", in.limit == null ? null : scanned.get("hasMore"));
        metadata.put("selected_sources", chosen);
        var reply = new LinkedHashMap<>(scanned);
        reply.put("metadata", metadata);
        return reply;
    }

    private static Long number(Object value) { return value instanceof Number n ? n.longValue() : null; }
    private static boolean requested(Entry e, Request in, NavigableSet<String> unpinned, Set<String> pins) {
        if (in.publishedDays == null || !e.sparse() || pins.contains(e.info_hash)) return true;
        var first = unpinned.ceiling(e.start_date);
        return first != null && first.compareTo(e.end_date) <= 0;
    }

    static boolean stale(Entry entry, NavigableMap<String, RangeEvidence.Child> children) {
        if (!InventoryRevisions.needsChildDigests(entry.period_kind, entry.sparse())) return false;
        var range = CatalogManifest.bounds(entry.period);
        return children.subMap(range.start().toString(), true, range.end().toString(), true).values().stream()
                .anyMatch(c -> !c.sparse() && InventoryRevisions.changed(entry.daily_sources, c.day(), c.digest()));
    }

    @SuppressWarnings("unchecked")
    private Supply inspect(Path root, Local local, Request in, List<String> unindexed) throws IOException {
        var e = local.entry;
        try {
            var visible = LocalFileEvidence.readable(root, e.file);
            var path = LocalFileEvidence.readable(root, ".state/history/" + e.info_hash + "/" + Path.of(e.file).getFileName());
            if (!local.matches(visible) || !local.matches(path)) return null;
            if (!e.sparse()) return new Supply(local, path, e.day_groups);
            var descriptor = matchingDescriptor(root, in, e);
            var from = e.start_date.compareTo(in.first) > 0 ? e.start_date : in.first;
            var to = e.end_date.compareTo(in.last) < 0 ? e.end_date : in.last;
            var index = parquet.groups(new MarketReadService.GroupsRequest(path.toString(), in.fields, in.timezone,
                    in.frequency, e.start_date, e.end_date, from, to, descriptor));
            if (index.get("groups") instanceof Map<?, ?> groups) {
                var slices = index.get("slices") instanceof Map<?, ?> sliceMap
                        ? (Map<String, List<ArchiveRowIndex.GroupSlice>>) sliceMap
                        : null;
                return new Supply(local, path, (Map<String, List<Integer>>) groups, slices,
                        index.get("row_order") instanceof String order ? order : null);
            }
            unindexed.add(e.period);
            return null;
        } catch (NoSuchFileException disappeared) { return null; }
        catch (IOException e1) { throw new IOException("Invalid Parquet package " + e.file + ": " + e1.getMessage() + "; run check explicitly", e1); }
    }

    private Map<String, Object> matchingDescriptor(Path root, Request in, Entry e) {
        Map<String, Object> candidate = in.packageDescriptors == null ? null : in.packageDescriptors.get(e.period);
        if (candidate == null && catalog != null) {
            try {
                String scope = in.scope != null && !in.scope.isBlank()
                        ? in.scope
                        : (in.frequency == null || in.frequency.isEmpty() ? in.dataset : in.dataset + "/" + in.frequency);
                String path = CatalogManifest.filePath(scope, e.period) + ".json";
                candidate = catalog.packageFile(root, path);
            } catch (IOException | IllegalArgumentException missing) {
                return null;
            }
        }
        if (candidate == null) return null;
        Object declaredHash = candidate.get("info_hash");
        if (declaredHash != null && !Objects.equals(declaredHash, e.info_hash)) return null;
        return ArchiveRowIndex.hasExplicitRowOrder(candidate) ? candidate : null;
    }

    private static List<String> unavailable(Request in, List<Entry> published, Map<String, Supply> supplies, Set<String> chosen) {
        if (in.publishedDays != null || !in.calendar.isEmpty() && Collections.min(in.calendar).compareTo(in.first) <= 0
                && Collections.max(in.calendar).compareTo(in.last) >= 0) return List.of();
        var covered = new TreeSet<>(chosen);
        for (var e : published) if (e.sparse() && supplies.containsKey(e.info_hash)) dates(in, e).forEach(covered::add);
        return published.stream().filter(e -> e.sparse() && !supplies.containsKey(e.info_hash)
                && dates(in, e).anyMatch(d -> !covered.contains(d))).map(Entry::period).toList();
    }

    private static java.util.stream.Stream<String> dates(Request in, Entry e) {
        LocalDate first = LocalDate.parse(e.start_date.compareTo(in.first) >= 0 ? e.start_date : in.first);
        LocalDate last = LocalDate.parse(e.end_date.compareTo(in.last) <= 0 ? e.end_date : in.last);
        return first.isAfter(last) ? java.util.stream.Stream.empty()
                : first.datesUntil(last.plusDays(1)).map(LocalDate::toString);
    }
}
