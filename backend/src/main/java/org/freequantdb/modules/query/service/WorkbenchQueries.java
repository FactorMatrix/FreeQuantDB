package org.freequantdb.modules.query.service;

import org.freequantdb.infrastructure.execution.ExecutionRouter;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.model.InventoryRevisions;
import org.freequantdb.modules.catalog.service.DatasetSchemaService;
import org.freequantdb.modules.query.vo.MarketRegistryView;
import org.freequantdb.modules.storage.api.InventoryReadApi;
import org.freequantdb.modules.storage.service.LocalPackageAdoption;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Path;
import java.time.*;
import java.util.*;

/**
 * Browser market and external-descriptor queries, including evidence checks, field projection and
 * paged exports.
 */
@Service
@SuppressWarnings("unchecked")
public class WorkbenchQueries {
    private static final int MAX_INSTRUMENT_MEMORY_SCOPES = 64;

    private final ObjectMapper mapper;
    private final MarketRegistryView registry;
    private final InventoryReadApi inventory;
    private final QuerySelection selection;
    private final VerifiedMarketRead market;
    private final DescriptorReadService external;
    private final DatasetSchemaService schemaService;
    private final LocalPackageAdoption adoption;
    private final ExecutionRouter router;
    private final Map<String, List<String>> instrumentCache = new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, List<String>> eldest) {
            return size() > MAX_INSTRUMENT_MEMORY_SCOPES;
        }
    };

    public WorkbenchQueries(
            ObjectMapper mapper,
            MarketRegistryView registry,
            InventoryReadApi inventory,
            QuerySelection selection,
            VerifiedMarketRead market,
            DescriptorReadService external,
            DatasetSchemaService schemaService,
            LocalPackageAdoption adoption,
            ExecutionRouter router) {
        this.mapper = mapper;
        this.registry = registry;
        this.inventory = inventory;
        this.selection = selection;
        this.market = market;
        this.external = external;
        this.schemaService = schemaService;
        this.adoption = adoption;
        this.router = router;
    }

    static DescriptorReadService.Descriptor descriptor(Map<String, Object> index) {
        return new DescriptorReadService.Descriptor(
                (List<String>) index.get("fields"),
                (String) index.get("instrument_column"),
                (String) index.get("time_column"));
    }

    private static boolean candidate(Map<String, Object> pack) {
        return ReadPolicy.candidate(
                pack.get("local_status"),
                pack.get("version_status"),
                pack.get("local_hash") != null,
                pack.get("sha256") instanceof String hash && !hash.isEmpty());
    }

    private Map<String, Object> physical(
            String root, Map<String, Object> index, List<Map<String, Object>> packages)
            throws IOException {
        var files =
                packages.stream()
                        .filter(WorkbenchQueries::candidate)
                        .map(p -> (String) p.get("file"))
                        .toList();
        return files.isEmpty()
                ? Map.of()
                : external.schema(
                        new DescriptorReadService.Schemas(descriptor(index), root, files));
    }

    public Map<String, Object> dataset(
            String root,
            Path database,
            Map<String, Object> index,
            List<Map<String, Object>> packages,
            Map<String, Object> statistics)
            throws IOException {
        var contract = registry.resolve(database, index);
        var declared = descriptor(index);
        List<String> symbols = List.of();
        Map<String, String> fields;
        Object timezone;
        boolean supported, timeFilter;
        String scope = CatalogManifest.requireScope(index);
        if (contract != null) {
            fields = contract.fields();
            timezone = contract.timezone();
            supported = true;
            String timeCol = declared.time() != null ? declared.time() : "";
            String timeType = fields.getOrDefault(timeCol, "");
            timeFilter = timeType.startsWith("timestamp") || timeType.equals("datetime");
            var ids = new HashSet<String>();
            for (var p : packages)
                if ("available".equals(p.get("local_status"))
                        && p.get("info_hash") instanceof String id) ids.add(id);
            symbols = inventory.suggestedSymbols(database, scope, ids);
        } else {
            var view = physical(root, index, packages);
            fields = (Map<String, String>) view.getOrDefault("fields", Map.of());
            supported = view.containsKey("fields");
            timeFilter = view.containsKey("timezone");
            timezone = view.get("timezone");
        }
        var fieldTypes = new LinkedHashMap<String, String>();
        for (String field : declared.fields()) fieldTypes.put(field, fields.get(field));
        var schema = new LinkedHashMap<String, Object>();
        schema.put("fields", fieldTypes);
        schema.put("field_order", declared.fields());
        schema.put("timezone", timezone);
        schema.put("query_supported", supported);
        schema.put("time_filter_supported", timeFilter);
        schema.put("instrument_optional", contract == null);
        schema.put("instrument_column", declared.instrument());
        schema.put("time_column", declared.time());
        var summary = new LinkedHashMap<>(index);
        summary.putAll(statistics);
        var schemaDefinition = schemaService.resolve(
                Path.of(root).toAbsolutePath().normalize(), scope, declared.fields(), fields);
        return Map.of(
                "schema", schema,
                "schema_definition", schemaDefinition,
                "summary", summary,
                "symbols", symbols);
    }

    public Map<String, Object> pack(
            String root, Path db, Map<String, Object> index, Map<String, Object> pack)
            throws IOException {
        boolean supported =
                registry.resolve(db, index) != null
                        ? "available".equals(pack.get("local_status"))
                                && "current".equals(pack.get("version_status"))
                        : !physical(root, index, List.of(pack)).isEmpty();
        var result = new LinkedHashMap<>(pack);
        result.put("query_supported", supported);
        return result;
    }

    private Map<String, List<?>> active(Path db, Map<String, Object> index) {
        return (Map<String, List<?>>)
                inventory.inventoryActiveFiles(Map.of(
                                "path",
                                db.toString(),
                                "scope",
                                CatalogManifest.requireScope(index)));
    }

    private static DescriptorReadService.Evidence proof(
            String root, Map<String, Object> pack, Map<String, List<?>> active) {
        String file = (String) pack.get("file"), digest = (String) pack.get("sha256");
        var local = active.get(file);
        if (!"current".equals(pack.get("version_status")))
            return new DescriptorReadService.Evidence(root, file, null, null, null, digest, false);
        if (local == null
                || (pack.get("info_hash") != null
                        ? !Objects.equals(local.get(0), pack.get("info_hash"))
                        : !Objects.equals(local.get(0), pack.get("local_hash")))
                || local.get(1) == null
                || local.get(2) == null)
            return new DescriptorReadService.Evidence(root, file, null, null, null, digest, true);
        return new DescriptorReadService.Evidence(
                root,
                file,
                (String) local.get(0),
                ((Number) local.get(1)).longValue(),
                ((Number) local.get(2)).longValue(),
                digest,
                false);
    }

    public Map<String, Object> instruments(
            String root, Path db, Map<String, Object> index, List<Map<String, Object>> packages)
            throws IOException {
        var eligible = packages.stream().filter(WorkbenchQueries::candidate).toList();
        if (eligible.isEmpty())
            return Map.of("value", Map.of("symbols", List.of()), "rowsScannedFiles", 0);
        var declared = descriptor(index);
        if (declared.instrument() == null || declared.instrument().isEmpty()) {
            return Map.of("value", Map.of("symbols", List.of()), "rowsScannedFiles", 0);
        }
        var scope = CatalogManifest.requireScope(index);
        boolean nativeMarket = registry.resolve(db, index) != null;
        var files = new HashMap<String, List<?>>();
        var entries = new HashMap<Object, Map<String, Object>>();
        var children = new TreeMap<String, RangeEvidence.Child>();
        if (eligible.stream().anyMatch(p -> "current".equals(p.get("version_status")))) {
            var state = inventory.instrumentInventoryByScope(db, scope);
            for (var row : state.active()) {
                var body = (Map<String, Object>) row.get("body");
                files.put(
                        (String) body.get("file"),
                        Arrays.asList(body.get("info_hash"), row.get("size"), row.get("mtime_ns")));
                entries.put(body.get("info_hash"), body);
            }
            for (var row : state.children()) {
                var child = mapper.convertValue(row, RangeEvidence.Child.class);
                children.merge(
                        child.day(),
                        child,
                        (a, b) -> InventoryRevisions.compare(a.slot(), b.slot()) > 0 ? a : b);
            }
        }
        var symbols = new TreeSet<String>();
        var items = new ArrayList<Map<String, Object>>();
        var keyBuilder = new StringBuilder(root).append('\0').append(scope).append('\0').append(declared.instrument());
        for (var pack : eligible) {
            var entry = entries.get(pack.get("info_hash"));
            if (nativeMarket
                    && (entry == null
                            || VerifiedMarketRead.stale(
                                    mapper.convertValue(entry, VerifiedMarketRead.Entry.class),
                                    children))) continue;
            var known =
                    entry != null && entry.get("symbols") instanceof List<?> list
                            ? (List<String>) list
                            : List.<String>of();
            if (!known.isEmpty()) {
                symbols.addAll(known);
                keyBuilder.append('\n').append("K:").append(pack.get("file")).append(':')
                        .append(known.size()).append(':').append(known.hashCode());
                continue;
            }
            var evidence = proof(root, pack, files);
            if (evidence.changed()) continue;
            keyBuilder.append('\n').append("F:").append(evidence.file()).append(':')
                    .append(Objects.toString(evidence.identity(), "")).append(':')
                    .append(Objects.toString(evidence.size(), "")).append(':')
                    .append(Objects.toString(evidence.modified(), "")).append(':')
                    .append(Objects.toString(evidence.sha256(), ""));
            var item = new LinkedHashMap<String, Object>();
            item.put("file", evidence.file());
            item.put("identity", evidence.identity());
            item.put("size", evidence.size());
            item.put("modified", evidence.modified());
            item.put("sha256", evidence.sha256());
            items.add(item);
        }
        String cacheKey = keyBuilder.toString();
        synchronized (instrumentCache) {
            List<String> cached = instrumentCache.get(cacheKey);
            if (cached != null) {
                return Map.of("value", Map.of("symbols", cached), "rowsScannedFiles", 0);
            }
        }
        int scannedFiles = 0;
        int incompleteFiles = 0;
        if (!items.isEmpty()) {
            var payload = Map.<String, Object>of("instrument", declared.instrument(), "items", items);
            var batch = router.execute(
                    null,
                    Path.of(root),
                    "query.instruments_batch",
                    payload,
                    Duration.ofMinutes(5),
                    null,
                    external::executeDataSideInstruments);
            if (batch.get("symbols") instanceof Collection<?> fetched) {
                for (Object item : fetched) {
                    if (item instanceof String text && !text.isEmpty()) symbols.add(text);
                }
            }
            if (batch.get("scanned_files") instanceof Number n) scannedFiles = n.intValue();
            if (batch.get("incomplete_files") instanceof Number n) incompleteFiles = n.intValue();
        }
        List<String> resolved = List.copyOf(symbols);
        // Never poison the in-memory scope cache when any package failed to read or verify.
        if (incompleteFiles == 0) {
            synchronized (instrumentCache) {
                instrumentCache.put(cacheKey, resolved);
            }
        }
        return Map.of("value", Map.of("symbols", resolved), "rowsScannedFiles", scannedFiles);
    }

    @FunctionalInterface
    public interface Packages {
        List<Map<String, Object>> get() throws IOException;
    }

    private record Criteria(
            String first,
            String last,
            String startTime,
            String endTime,
            List<String> fields,
            List<String> symbols,
            boolean all,
            boolean partial,
            boolean csv,
            int limit,
            BigInteger offset) {
        long physicalOffset() {
            return offset.min(BigInteger.valueOf(Long.MAX_VALUE)).longValueExact();
        }
    }

    private Criteria criteria(
            Map<String, Object> args,
            Map<String, Object> index,
            MarketRegistryView.Contract contract) {
        var declared = descriptor(index);
        String first = date(args.get("start_date")), last = date(args.get("end_date"));
        QuerySelection.checkBounds(first, last);
        String start = (String) args.get("start_time"), end = (String) args.get("end_time");
        boolean all = args.get("instruments") == null || List.of().equals(args.get("instruments"));
        var page = (Map<String, BigInteger>) selection.queryPage(args);
        var select = new LinkedHashMap<String, Object>();
        select.put("allowed", declared.fields());
        var keys = new ArrayList<String>(2);
        if (declared.instrument() != null && !declared.instrument().isEmpty()) keys.add(declared.instrument());
        if (declared.time() != null && !declared.time().isEmpty()) keys.add(declared.time());
        select.put("keys", keys);
        if (contract != null) {
            select.put("frequency", contract.frequency());
        }
        select.put("instruments", all ? null : args.get("instruments"));
        select.put("fields", args.get("fields"));
        select.put("exact_projection", true);
        select.put("adjust", args.getOrDefault("adjust_type", "none"));
        select.put("startTime", start);
        select.put("endTime", end);
        select.put("descriptor", contract == null);
        if (contract != null) {
            select.put("patterns", contract.patterns());
            select.put("asset", contract.asset());
        }
        var plan = (Map<String, List<String>>) selection.querySelect(select);
        return new Criteria(
                first,
                last,
                start,
                end,
                plan.get("fields"),
                plan.get("instruments"),
                all,
                Boolean.TRUE.equals(args.get("allow_partial")),
                Boolean.TRUE.equals(args.get("export")),
                page.get("limit").intValueExact(),
                page.get("offset"));
    }

    public Map<String, Object> query(
            String root,
            Path db,
            Map<String, Object> index,
            Map<String, Object> args,
            Packages packages)
            throws IOException {
        var contract =
                registry.resolve(
                        db,
                        index,
                        (Map<String, Map<String, String>>)
                                args.getOrDefault("patternOverrides", Map.of()));
        var criteria = criteria(args, index, contract);
        String scope = CatalogManifest.requireScope(index);
        if (adoption != null) {
            var adopted = adoption.adoptScopeRange(Path.of(root), scope, criteria.first, criteria.last);
            if (!adopted.failures().isEmpty()) {
                throw new IllegalArgumentException(LocalPackageAdoption.formatFailures(adopted.failures()));
            }
        }
        var read =
                contract != null
                        ? marketPage(root, index, contract, criteria)
                        : descriptorPage(root, db, index, packages.get(), criteria);
        var records = (List<Map<String, Object>>) read.getOrDefault("records", List.of());
        var value = new LinkedHashMap<String, Object>();
        value.put("records", records);
        value.put("metadata", read.get("metadata"));
        value.put("offset", criteria.offset);
        value.put("limit", criteria.limit);
        value.put(
                "next_offset",
                Boolean.TRUE.equals(read.get("hasMore"))
                        ? criteria.offset.add(BigInteger.valueOf(records.size()))
                        : null);
        var result = new LinkedHashMap<String, Object>();
        result.put("value", criteria.csv ? (CsvPage) out -> csv(out, criteria.fields, records, contract == null) : value);
        for (String key : List.of("projection", "groupsRead", "rowsRead", "filesOpened"))
            if (read.containsKey(key)) result.put(key, read.get(key));
        return result;
    }

    private Map<String, Object> marketPage(
            String root,
            Map<String, Object> index,
            MarketRegistryView.Contract contract,
            Criteria query)
            throws IOException {
        var body = contract.body();
        var instruments =
                (Map<String, Map<String, Map<String, Object>>>)
                        body.getOrDefault("instruments", Map.of());
        String frequency = contract.bar();
        String scope = CatalogManifest.requireScope(index);
        var request =
                new VerifiedMarketRead.Request(
                        root,
                        scope,
                        contract.dataset(),
                        frequency,
                        query.first,
                        query.last,
                        contract.fields(),
                        contract.timezone(),
                        query.fields,
                        query.symbols,
                        query.all,
                        query.partial,
                        micros(query.startTime, true),
                        micros(query.endTime, false),
                        (long) query.limit,
                        query.physicalOffset(),
                        null,
                        List.copyOf(contract.calendar()),
                        null,
                        Map.of(),
                        registry.readableHashes(body, frequency),
                        (String) body.get("source"),
                        Boolean.TRUE.equals(body.get("synthetic")),
                        instruments);
        var read = market.read(request, query.csv);
        if (read.get("error") instanceof String error) throw new IllegalArgumentException(error);
        return read;
    }

    private Map<String, Object> descriptorPage(
            String root,
            Path db,
            Map<String, Object> index,
            List<Map<String, Object>> rows,
            Criteria query)
            throws IOException {
        var range = (Map<String, String>) index.getOrDefault("provided_range", Map.of());
        String lower = range.get("start_date"), upper = range.get("end_date");
        var periods =
                rows.stream()
                        .map(
                                p ->
                                        new ReadPolicy.Package(
                                                (String) p.get("period"),
                                                mapper.convertValue(
                                                        p.get("daily_rows"),
                                                        new com.fasterxml.jackson.core.type
                                                                        .TypeReference<
                                                                Map<String, Long>>() {})))
                        .toList();
        var chosen =
                (List<Map<String, Object>>)
                        ReadPolicy.external(
                                new ReadPolicy.External(
                                        lower != null && query.first.compareTo(lower) < 0
                                                ? lower
                                                : query.first,
                                        upper != null && query.last.compareTo(upper) > 0
                                                ? upper
                                                : query.last,
                                        periods));
        var unavailable = new ArrayList<String>();
        var ready = new ArrayList<DescriptorReadService.Package>();
        Map<String, List<?>> files = null;
        for (var item : chosen) {
            var pack = rows.get(((Number) item.get("position")).intValue());
            if (!candidate(pack) && pack.get("path") instanceof String descriptorPath && !descriptorPath.isBlank()
                    && (pack.get("sha256") instanceof String s && !s.isEmpty()
                        || pack.get("magnet") instanceof String m && !m.isEmpty())) {
                try {
                    var outcome = adoption.adoptPackage(Path.of(root), descriptorPath);
                    if (outcome.status() == LocalPackageAdoption.Status.ADOPTED
                            || outcome.status() == LocalPackageAdoption.Status.CACHED) {
                        pack = new LinkedHashMap<>(pack);
                        pack.put("local_status", "available");
                        pack.put("version_status", "current");
                        if (outcome.localHash() != null) pack.put("local_hash", outcome.localHash());
                        if (outcome.infoHash() != null) pack.put("info_hash", outcome.infoHash());
                    }
                } catch (IOException ignored) {
                    // Fall through to unavailable reporting below.
                }
            }
            if (!candidate(pack)) {
                unavailable.add((String) pack.get("period"));
                continue;
            }
            if (files == null && "current".equals(pack.get("version_status")))
                files = active(db, index);
            var days = new HashSet<LocalDate>();
            for (var day : (List<String>) item.get("days")) days.add(LocalDate.parse(day));
            ready.add(
                    new DescriptorReadService.Package(
                            proof(root, pack, files == null ? Map.of() : files), days, pack));
        }
        if (!query.partial && !unavailable.isEmpty())
            throw new IllegalArgumentException(
                    "Missing/unverified packages="
                            + unavailable
                            + "; download or verify them first");
        var read =
                new LinkedHashMap<>(
                        external.page(
                                new DescriptorReadService.Query(
                                        descriptor(index),
                                        ready,
                                        Set.copyOf(query.symbols),
                                        query.fields,
                                        query.startTime,
                                        query.endTime,
                                        query.limit,
                                        query.physicalOffset())));
        read.put(
                "metadata",
                Map.of("page_has_more", read.get("hasMore"), "unavailable_packages", unavailable));
        return read;
    }

    private static String date(Object raw) {
        if (!(raw instanceof String text))
            throw new IllegalArgumentException("Expected a trading date");
        return LocalDate.parse(
                        text,
                        text.matches("[0-9]{8}")
                                ? java.time.format.DateTimeFormatter.BASIC_ISO_DATE
                                : java.time.format.DateTimeFormatter.ISO_LOCAL_DATE)
                .toString();
    }

    static Long micros(String text, boolean lower) {
        if (text == null) return null;
        var instant = OffsetDateTime.parse(text).toInstant();
        return Math.addExact(
                        Math.multiplyExact(instant.getEpochSecond(), 1000000),
                        instant.getNano() / 1000)
                + (lower && instant.getNano() % 1000 != 0 ? 1 : 0);
    }

    private static final com.fasterxml.jackson.core.util.MinimalPrettyPrinter JSON_IN_CSV =
            new com.fasterxml.jackson.core.util.MinimalPrettyPrinter() {
                @Override
                public void writeObjectEntrySeparator(com.fasterxml.jackson.core.JsonGenerator json)
                        throws IOException {
                    json.writeRaw(", ");
                }

                @Override
                public void writeArrayValueSeparator(com.fasterxml.jackson.core.JsonGenerator json)
                        throws IOException {
                    json.writeRaw(", ");
                }

                @Override
                public void writeObjectFieldValueSeparator(
                        com.fasterxml.jackson.core.JsonGenerator json) throws IOException {
                    json.writeRaw(": ");
                }
            };

    /** HTTP writes each row directly. Only the SDK JSON protocol needs the complete string. */
    @FunctionalInterface
    public interface CsvPage {
        void writeTo(Appendable output) throws IOException;

        @com.fasterxml.jackson.annotation.JsonValue
        default String asText() throws IOException {
            var text = new StringBuilder();
            writeTo(text);
            return text.toString();
        }
    }

    private void csv(Appendable out, List<String> fields, List<Map<String, Object>> records, boolean descriptor)
            throws IOException {
        String newline = descriptor ? "\r\n" : "\n";
        writeRow(out, fields.stream().map(WorkbenchQueries::csvText).toList(), newline);
        for (var record : records) {
            var values = new ArrayList<String>();
            for (String field : fields) {
                Object value = record.get(field);
                if (value instanceof Map<?, ?> || value instanceof List<?>)
                    values.add(mapper.writer(JSON_IN_CSV).writeValueAsString(value));
                else if (value instanceof Boolean b) values.add(b ? "True" : "False");
                else if (value instanceof String text) values.add(csvText(text));
                else values.add(value == null ? "" : value.toString());
            }
            writeRow(out, values, newline);
        }
    }

    static String csvText(String value) {
        String stripped = value.stripLeading();
        if (!stripped.isEmpty() && "=+-@".indexOf(stripped.charAt(0)) >= 0) return "'" + value;
        return value;
    }

    private static void writeRow(Appendable out, List<String> values, String newline) throws IOException {
        for (int i = 0; i < values.size(); i++) {
            if (i > 0) out.append(',');
            String value = values.get(i);
            if (value.contains(",")
                    || value.contains("\"")
                    || value.contains("\r")
                    || value.contains("\n")
                    || values.size() == 1 && value.isEmpty())
                out.append('"').append(value.replace("\"", "\"\"")).append('"');
            else out.append(value);
        }
        out.append(newline);
    }
}
