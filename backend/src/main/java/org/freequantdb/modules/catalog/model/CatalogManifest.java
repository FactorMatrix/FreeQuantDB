package org.freequantdb.modules.catalog.model;

import org.freequantdb.infrastructure.metainfo.MagnetParser;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.service.CatalogPresentation;

import org.springframework.stereotype.Service;

import java.math.BigInteger;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.YearMonth;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.regex.Pattern;

/** Validation of public v6 manifests with arbitrary-depth scopes and unified flat labels. */
@Service
public class CatalogManifest {
    public static final int SCHEMA_VERSION = 6;
    public static final int MAX_SCOPE_DEPTH = 16;
    private static final Pattern SEGMENT = Pattern.compile("[a-z0-9][a-z0-9_-]{0,63}");
    private static final Pattern PERIOD = Pattern.compile("(?:[0-9]{4}|[0-9]{6}|[0-9]{8})");
    private static final Pattern DATE = Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}");
    private static final Pattern HEX40 = Pattern.compile("[0-9a-f]{40}");
    private static final Pattern HEX64 = Pattern.compile("[0-9a-f]{64}");
    private static final List<String> LEGACY_LABEL_GROUPS =
            List.of("market", "asset", "data_type", "frequency");
    private static final Set<String> LEGACY_LABEL_GROUP_SET = Set.copyOf(LEGACY_LABEL_GROUPS);
    private static final Set<String> DATASET =
            Set.of("schema_version", "name", "fields");
    private static final Set<String> DATASET_OPTIONAL =
            Set.of(
                    "instrument_column",
                    "time_column",
                    "kind",
                    "frequency",
                    "archive_timezone",
                    "provided_range",
                    "period_states");
    private static final Set<String> PACKAGE =
            Set.of(
                    "start_date",
                    "end_date",
                    "rows",
                    "data_days",
                    "size_bytes",
                    "daily_rows");
    private static final Set<String> PACKAGE_OPTIONAL =
            Set.of("instruments", "magnet", "sha256", "row_date_runs", "row_date_order", "rollup");

    @SdkOperation("manifest.scope")
    public Object manifestScope(Map<String, Object> a) {
        return identity(a.get("scope"));
    }

    @SdkOperation("manifest.cli_scope")
    public Object manifestCliScope(Map<String, Object> a) {
        return cliScope(a.get("scope"), Boolean.TRUE.equals(a.get("dailyDefault")));
    }

    @SdkOperation("manifest.path")
    public Object manifestPath(Map<String, Object> a) {
        return location(a.get("scope"), a.get("period")).path;
    }

    @SdkOperation("manifest.bounds")
    public Object manifestBounds(Map<String, Object> a) {
        var range = bounds(a.get("period"));
        require(range.kind.equals(a.get("kind")), "Invalid market package period");
        return List.of(range.start.toString(), range.end.toString());
    }

    @SdkOperation("manifest.identity")
    public Object manifestIdentity(Map<String, Object> a) {
        var location = fromPath(a.get("path"));
        var id = new LinkedHashMap<>(location.identity);
        id.put("period", location.period);
        id.put("period_kind", location.range.kind);
        id.put("path", location.path);
        return List.of(id, location.range.start.toString(), location.range.end.toString());
    }

    @SdkOperation("manifest.labels")
    public Object manifestLabels(Map<String, Object> a) {
        return normalizeLabels(a.get("payload"));
    }

    @SdkOperation("manifest.dataset")
    public Object manifestDataset(Map<String, Object> a) {
        return dataset(a.get("path"), a.get("payload"));
    }

    @SdkOperation("manifest.packages")
    public Object manifestPackages(Map<String, Object> a) {
        return CatalogPresentation.objects(a, "items").stream()
                                    .map(
                                            item -> {
                                                try {
                                                    return Map.of("result", parsePackage(item));
                                                } catch (IllegalArgumentException e) {
                                                    return Map.of("error", e.getMessage());
                                                }
                                            })
                                    .toList();
    }

    @SdkOperation("manifest.root")
    public Object manifestRoot(Map<String, Object> a) {
        root(a.get("payload"));
        return true;
    }

    @SdkOperation("manifest.rollup")
    public Object manifestRollup(Map<String, Object> a) {
        rollup(a.get("period"), a.get("recipe"));
        return true;
    }

    public static void require(boolean yes, String error) {
        if (!yes) throw new IllegalArgumentException(error);
    }

    private static boolean matches(Pattern regex, Object s) {
        return s instanceof String v && regex.matcher(v).matches();
    }

    private static boolean label(Object s) {
        return s instanceof String v && !v.isBlank();
    }

    private static boolean integer(Object n) {
        return n instanceof Integer
                || n instanceof Long
                || n instanceof BigInteger
                || n instanceof Short
                || n instanceof Byte;
    }

    private static BigInteger number(Object n) {
        return new BigInteger(n.toString());
    }

    private static boolean equalsInt(Object n, int v) {
        return integer(n) && number(n).equals(BigInteger.valueOf(v));
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> map(Object value) {
        return (Map<String, Object>) value;
    }

    private static Map<String, Object> fields(
            Object input, Set<String> required, Set<String> optional, String error) {
        require(input instanceof Map<?, ?>, error);
        var data = map(input);
        require(
                data.keySet().containsAll(required)
                        && data.keySet().stream()
                                .allMatch(k -> required.contains(k) || optional.contains(k)),
                error);
        return data;
    }

    public static String validateScope(Object raw) {
        require(raw instanceof String, "Dataset scope must be a relative slash-separated path");
        String scope = (String) raw;
        require(!scope.isEmpty() && !scope.startsWith("/") && !scope.endsWith("/"),
                "Dataset scope must be a canonical relative path without leading or trailing slashes");
        require(scope.indexOf('\\') < 0 && scope.indexOf(':') < 0,
                "Dataset scope contains illegal path separators");
        var parts = scope.split("/", -1);
        require(parts.length >= 1 && parts.length <= MAX_SCOPE_DEPTH
                        && Arrays.stream(parts).allMatch(s -> matches(SEGMENT, s)),
                "Dataset scope must contain 1.." + MAX_SCOPE_DEPTH + " valid path segments");
        return scope;
    }

    public static void validateDataset(String dataset) {
        validateScope(dataset);
    }

    public static String scopeOfPackage(String raw) {
        require(raw instanceof String && ((String) raw).endsWith(".parquet.json"),
                "Expected a Parquet package descriptor path");
        String p = (String) raw;
        require(!p.startsWith("/") && !p.endsWith("/") && p.indexOf('\\') < 0 && p.indexOf(':') < 0,
                "Noncanonical Parquet package descriptor path");
        var parts = p.split("/", -1);
        String name = parts[parts.length - 1];
        String period = name.substring(0, name.length() - 13);
        bounds(period);
        int archiveSegments = period.length() == 4 ? 2 : 3;
        require(parts.length > archiveSegments, "Noncanonical Parquet package descriptor path");
        String scope = String.join("/", Arrays.copyOfRange(parts, 0, parts.length - archiveSegments));
        validateScope(scope);
        var loc = location(scope, period);
        require(loc.path.equals(p), "Noncanonical Parquet package descriptor path");
        return scope;
    }

    /**
     * Resolve dataset identity strictly from the full relative {@code scope}.
     * Never infers market, asset, data_type, or frequency from path position.
     */
    public static Map<String, Object> identity(Object raw) {
        String scope = validateScope(raw);
        return Map.of("scope", scope);
    }

    /**
     * Derive the legacy (dataset, frequency) storage pair for compatibility with existing
     * SQLite composite keys and Python SDK calls. When no explicit frequency is supplied,
     * stores {@code dataset = scope} and {@code frequency = ""}.
     */
    public static String storageDataset(String scope, Map<String, ?> index) {
        if (index != null && index.get("frequency") instanceof String freq && !freq.isEmpty()
                && scope.endsWith("/" + freq) && scope.length() > freq.length() + 1) {
            return scope.substring(0, scope.length() - freq.length() - 1);
        }
        return scope;
    }

    public static String storageFrequency(String scope, Map<String, ?> index) {
        if (index != null && index.get("frequency") instanceof String freq && !freq.isEmpty()) {
            return freq;
        }
        return "";
    }

    private static Map<String, Object> cliScope(Object raw, boolean dailyDefault) {
        Map<String, Object> result = new LinkedHashMap<>();
        if (raw == null) {
            result.put("dataset", null);
            result.put("frequency", null);
            return result;
        }
        String scope = validateScope(raw);
        var parts = scope.split("/", -1);
        if (parts.length == 4) {
            result.put("dataset", String.join("/", parts[0], parts[1], parts[2]));
            result.put("frequency", parts[3]);
        } else if (parts.length == 3) {
            result.put("dataset", scope);
            result.put("frequency", dailyDefault ? "1d" : null);
        } else {
            result.put("dataset", scope);
            result.put("frequency", null);
        }
        return result;
    }

    public static LocalDate date(Object v) {
        if (!matches(DATE, v) || ((String) v).startsWith("0000")) return null;
        try {
            return LocalDate.parse((String) v);
        } catch (DateTimeException e) {
            return null;
        }
    }

    public static final String ROLLUP_FORMAT = "fqdb-parquet-v1";
    public static final String ROLLUP_ARROW = "26.0.1";
    public static final int ROLLUP_PIECE_SIZE = 262144;

    public record Period(String kind, LocalDate start, LocalDate end) {}

    public static Period bounds(Object raw) {
        require(matches(PERIOD, raw), "Invalid market package period");
        String p = (String) raw;
        try {
            int year = Integer.parseInt(p.substring(0, 4));
            if (year == 0) throw new DateTimeException("Year zero");
            if (p.length() == 4)
                return new Period("year", LocalDate.of(year, 1, 1), LocalDate.of(year, 12, 31));
            var month = YearMonth.of(year, Integer.parseInt(p.substring(4, 6)));
            if (p.length() == 6) return new Period("month", month.atDay(1), month.atEndOfMonth());
            var day = month.atDay(Integer.parseInt(p.substring(6, 8)));
            return new Period("day", day, day);
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("Invalid market package date");
        }
    }

    private record Location(
            Map<String, Object> identity, String path, String period, Period range) {}

    private static Location location(Object scope, Object rawPeriod) {
        var b = bounds(rawPeriod);
        String period = (String) rawPeriod;
        var id = identity(scope);
        String folder =
                scope
                        + "/"
                        + period.substring(0, 4)
                        + (period.length() > 4 ? "/" + period.substring(4, 6) : "");
        return new Location(id, folder + "/" + period + ".parquet.json", period, b);
    }

    public static String filePath(String scope, Object period) {
        String path = location(scope, period).path;
        return path.substring(0, path.length() - 5);
    }

    private static Location fromPath(Object raw) {
        String scope = scopeOfPackage(raw instanceof String s ? s : null);
        String p = (String) raw;
        String name = p.substring(p.lastIndexOf('/') + 1);
        return location(scope, name.substring(0, name.length() - 13));
    }

    private static Location fromPath(Object raw, Set<String> knownScopes) {
        require(
                raw instanceof String && ((String) raw).endsWith(".parquet.json"),
                "Expected a Parquet package descriptor path");
        String p = (String) raw;
        String scope = scopeOfPackage(p);
        require(knownScopes.contains(scope), "Package references an unlisted dataset: " + p);
        String name = p.substring(p.lastIndexOf('/') + 1);
        return location(scope, name.substring(0, name.length() - 13));
    }

    public static Map<String, Object> datasetIdentity(Object path) {
        require(
                path instanceof String && ((String) path).endsWith("/index.json"),
                "Expected a dataset index path");
        String p = (String) path;
        require(!p.equals("/index.json"), "Root catalog index.json is not a dataset descriptor");
        return identity(p.substring(0, p.length() - 11));
    }

    /**
     * Validate {@code labels.json} and normalize it into a flat dictionary mapping relative paths
     * or raw node names to display strings.
     *
     * <p>Legacy grouped dictionaries ({@code market}, {@code asset}, {@code data_type},
     * {@code frequency}) are converted cleanly at this read boundary.
     */
    public static Map<String, String> normalizeLabels(Object value) {
        require(value instanceof Map<?, ?>, "Catalog labels must be a JSON object");
        var input = map(value);
        var flat = new LinkedHashMap<String, String>();
        if (input.isEmpty()) return flat;
        boolean hasString = input.values().stream().anyMatch(String.class::isInstance);
        boolean hasMap = input.values().stream().anyMatch(Map.class::isInstance);
        require(!(hasString && hasMap),
                "Catalog labels must not mix flat strings with grouped dictionaries");
        if (hasMap) {
            require(input.keySet().stream().allMatch(LEGACY_LABEL_GROUP_SET::contains),
                    "Legacy grouped catalog labels must use market, asset, data_type or frequency");
            for (String group : LEGACY_LABEL_GROUPS) {
                if (!(input.get(group) instanceof Map<?, ?> entries)) continue;
                for (var entry : entries.entrySet()) {
                    require(entry.getKey() instanceof String key && matches(SEGMENT, key)
                                    && label(entry.getValue()),
                            "Catalog " + group + " labels must map scope codes to display strings");
                    flat.putIfAbsent((String) entry.getKey(), (String) entry.getValue());
                }
            }
            return flat;
        }
        for (var entry : input.entrySet()) {
            String key = validateScope(entry.getKey());
            require(label(entry.getValue()),
                    "Catalog label for '" + key + "' must be a non-blank display string");
            flat.put(key, (String) entry.getValue());
        }
        return flat;
    }

    public static void labels(Object value) {
        normalizeLabels(value);
    }

    /**
     * Resolve display names node-by-node for a dataset {@code scope} using a flat label dictionary.
     * For each node prefix from catalog root:
     * <ol>
     *   <li>Full node path match (e.g. {@code cn/index/info/weight})</li>
     *   <li>Raw segment name match (e.g. {@code weight})</li>
     *   <li>Omitted (caller falls back to raw segment name)</li>
     * </ol>
     */
    public static Map<String, String> resolvePathLabels(String scope, Map<String, String> flatLabels) {
        if (flatLabels == null || flatLabels.isEmpty()) return Map.of();
        String valid = validateScope(scope);
        var parts = valid.split("/", -1);
        var resolved = new LinkedHashMap<String, String>();
        String prefix = "";
        for (String part : parts) {
            prefix = prefix.isEmpty() ? part : prefix + "/" + part;
            String hit = flatLabels.get(prefix);
            if (hit == null) hit = flatLabels.get(part);
            if (hit != null) resolved.put(prefix, hit);
        }
        return resolved;
    }

    /**
     * Normalize stored per-source {@code catalog_labels} from {@code .state/catalog/sync.json}.
     * Supports both the new prefix-path map and legacy dimension-keyed maps ({@code market}, etc.).
     */
    public static Map<String, String> resolveStoredLabels(String scope, Map<?, ?> stored) {
        if (stored == null || stored.isEmpty()) return Map.of();
        String valid = validateScope(scope);
        var parts = valid.split("/", -1);
        boolean legacy = parts.length == 4
                && stored.keySet().stream().allMatch(k -> k instanceof String s && LEGACY_LABEL_GROUP_SET.contains(s))
                && stored.values().stream().allMatch(String.class::isInstance);
        var resolved = new LinkedHashMap<String, String>();
        if (legacy) {
            String prefix = "";
            for (int i = 0; i < parts.length; i++) {
                prefix = prefix.isEmpty() ? parts[i] : prefix + "/" + parts[i];
                Object val = stored.get(LEGACY_LABEL_GROUPS.get(i));
                if (val instanceof String text && !text.isBlank()) resolved.put(prefix, text);
            }
            return resolved;
        }
        for (var entry : stored.entrySet()) {
            if (entry.getKey() instanceof String key && entry.getValue() instanceof String val && !val.isBlank()) {
                resolved.put(key, val);
            }
        }
        return resolved;
    }

    public static Map<String, Object> dataset(Object path, Object payload) {
        var id = new LinkedHashMap<>(datasetIdentity(path));
        var d =
                fields(
                        payload,
                        DATASET,
                        DATASET_OPTIONAL,
                        "Invalid dataset descriptor fields");
        require(equalsInt(d.get("schema_version"), SCHEMA_VERSION),
                "不支持的目录协议版本：预期 schema_version=" + SCHEMA_VERSION);
        require(
                d.get("fields") instanceof List<?> cols
                        && !cols.isEmpty()
                        && cols.stream().allMatch(CatalogManifest::label)
                        && new HashSet<>(cols).size() == cols.size(),
                "Dataset fields must be a list of distinct column names");
        var cols = (List<?>) d.get("fields");
        require(label(d.get("name")), "Dataset must have a display name");
        Object instCol = d.get("instrument_column");
        Object timeCol = d.get("time_column");
        if (instCol != null) {
            require(instCol instanceof String s && !s.isBlank() && cols.contains(s),
                    "Dataset instrument_column must reference a field in fields");
        }
        if (timeCol != null) {
            require(timeCol instanceof String s && !s.isBlank() && cols.contains(s),
                    "Dataset time_column must reference a field in fields");
        }
        if (instCol != null && timeCol != null) {
            require(!Objects.equals(instCol, timeCol),
                    "Dataset instrument_column and time_column must name distinct fields");
        }
        if (d.containsKey("kind") && d.get("kind") != null) {
            require(matches(SEGMENT, d.get("kind")),
                    "Dataset kind must be a valid identifier matching [a-z0-9][a-z0-9_-]{0,63}");
        }
        if (d.containsKey("frequency") && d.get("frequency") != null) {
            require(matches(SEGMENT, d.get("frequency")),
                    "Dataset frequency must be a valid identifier matching [a-z0-9][a-z0-9_-]{0,63}");
            id.put("frequency", d.get("frequency"));
        }
        if (d.containsKey("archive_timezone") && d.get("archive_timezone") != null) {
            require(d.get("archive_timezone") instanceof String tz && !tz.isBlank(),
                    "Dataset archive_timezone must be a valid IANA timezone");
            try {
                java.time.ZoneId.of((String) d.get("archive_timezone"));
            } catch (DateTimeException e) {
                throw new IllegalArgumentException("Dataset archive_timezone must be a valid IANA timezone");
            }
        }
        if (d.containsKey("provided_range") && d.get("provided_range") != null) {
            var b =
                    fields(
                            d.get("provided_range"),
                            Set.of("start_date", "end_date"),
                            Set.of(),
                            "Invalid dataset provided_range");
            LocalDate start = date(b.get("start_date"));
            LocalDate end = date(b.get("end_date"));
            require(
                    start != null && end != null && !start.isAfter(end),
                    "Invalid dataset provided_range");
        }
        if (d.containsKey("period_states") && d.get("period_states") != null) {
            require(
                    d.get("period_states") instanceof Map<?, ?>,
                    "Dataset period_states must map compact periods to integer 0");
            validatePeriodStates(map(d.get("period_states")));
        }
        id.put("path", path);
        return id;
    }

    public static boolean declaredEmpty(Map<String, ?> states, String day) {
        String key = day.replace("-", "");
        return states.containsKey(key) || states.containsKey(key.substring(0, 6))
                || states.containsKey(key.substring(0, 4));
    }

    /** Expand compact declarations only inside the requested interval. */
    public static Set<String> emptyDays(Map<String, ?> states, String first, String last) {
        Set<String> days = new TreeSet<>();
        for (String key : states.keySet()) {
            var period = bounds(key);
            var start = period.start();
            if (first != null && first.compareTo(start.toString()) > 0) start = LocalDate.parse(first);
            var end = period.end();
            if (last != null && last.compareTo(end.toString()) < 0) end = LocalDate.parse(last);
            for (var d = start; !d.isAfter(end); d = d.plusDays(1)) days.add(d.toString());
        }
        return days;
    }

    /** Validate v6 period_states: compact YYYY/YYYYMM/YYYYMMDD keys mapped strictly to integer 0, no overlaps. */
    public static List<Period> validatePeriodStates(Map<String, Object> states) {
        var ranges = new ArrayList<Period>();
        for (var e : states.entrySet()) {
            Period p = bounds(e.getKey());
            require(equalsInt(e.getValue(), 0),
                    "Dataset period_states value must be integer 0 for period " + e.getKey());
            ranges.add(p);
        }
        ranges.sort(Comparator.comparing(Period::start).thenComparing(Period::end));
        for (int i = 1; i < ranges.size(); i++) {
            require(ranges.get(i).start.isAfter(ranges.get(i - 1).end),
                    "Dataset period_states periods must not overlap: "
                            + ranges.get(i - 1).start + ".." + ranges.get(i - 1).end
                            + " vs " + ranges.get(i).start + ".." + ranges.get(i).end);
        }
        return ranges;
    }

    /** Validate row_date_runs: [ISO date, positive int] pairs covering all rows, consecutive same dates merged. */
    public static Map<String, BigInteger> validateRowDateRuns(
            Object rawRuns, Period range, BigInteger expectedRows) {
        require(rawRuns instanceof List<?> list && !list.isEmpty(),
                "row_date_runs must be a non-empty list of [date, positive_count] pairs");
        var list = (List<?>) rawRuns;
        var totals = new LinkedHashMap<String, BigInteger>();
        BigInteger sum = BigInteger.ZERO;
        LocalDate prevDate = null;
        for (Object item : list) {
            require(item instanceof List<?> pair && pair.size() == 2,
                    "Each row_date_runs entry must be a [date, count] pair");
            var pair = (List<?>) item;
            LocalDate d = date(pair.get(0));
            Object countObj = pair.get(1);
            require(d != null && !d.isBefore(range.start) && !d.isAfter(range.end),
                    "row_date_runs date falls outside package natural period");
            require(integer(countObj) && number(countObj).signum() > 0,
                    "row_date_runs count must be a positive integer");
            require(!d.equals(prevDate),
                    "row_date_runs must merge consecutive entries with the same date");
            prevDate = d;
            var count = number(countObj);
            sum = sum.add(count);
            totals.merge(d.toString(), count, BigInteger::add);
        }
        require(sum.equals(expectedRows),
                "row_date_runs counts must sum to package rows");
        return totals;
    }

    /** Compress a set of confirmed-zero dates into the largest non-overlapping YYYY / YYYYMM / YYYYMMDD periods. */
    public static Map<String, Integer> compressZeroDates(Collection<LocalDate> dates) {
        var remaining = new TreeSet<>(dates);
        var out = new LinkedHashMap<String, Integer>();
        var years = new TreeSet<Integer>();
        for (LocalDate d : remaining) years.add(d.getYear());
        for (int year : years) {
            LocalDate yStart = LocalDate.of(year, 1, 1);
            LocalDate yEnd = LocalDate.of(year, 12, 31);
            boolean fullYear = true;
            for (LocalDate d = yStart; !d.isAfter(yEnd); d = d.plusDays(1)) {
                if (!remaining.contains(d)) {
                    fullYear = false;
                    break;
                }
            }
            if (fullYear) {
                out.put(String.format("%04d", year), 0);
                continue;
            }
            for (int month = 1; month <= 12; month++) {
                YearMonth ym = YearMonth.of(year, month);
                LocalDate mStart = ym.atDay(1);
                LocalDate mEnd = ym.atEndOfMonth();
                boolean fullMonth = true;
                for (LocalDate d = mStart; !d.isAfter(mEnd); d = d.plusDays(1)) {
                    if (!remaining.contains(d)) {
                        fullMonth = false;
                        break;
                    }
                }
                if (fullMonth) {
                    out.put(String.format("%04d%02d", year, month), 0);
                } else {
                    for (LocalDate d = mStart; !d.isAfter(mEnd); d = d.plusDays(1)) {
                        if (remaining.contains(d)) {
                            out.put(String.format("%04d%02d%02d", year, month, d.getDayOfMonth()), 0);
                        }
                    }
                }
            }
        }
        return out;
    }

    /** Ensure active package natural periods do not overlap each other or any declared period_states. */
    public static void checkNoOverlaps(List<Period> packageRanges, List<Period> zeroRanges) {
        var sorted = new ArrayList<>(packageRanges);
        sorted.sort(Comparator.comparing(Period::start).thenComparing(Period::end));
        for (int i = 1; i < sorted.size(); i++) {
            require(sorted.get(i).start.isAfter(sorted.get(i - 1).end),
                    "Active package natural periods must not overlap");
        }
        for (Period zero : zeroRanges) {
            for (Period pkg : sorted) {
                boolean disjoint = zero.end.isBefore(pkg.start) || zero.start.isAfter(pkg.end);
                require(disjoint,
                        "period_states overlaps active package natural period: "
                                + zero.start + ".." + zero.end + " vs " + pkg.start + ".." + pkg.end);
            }
        }
    }

    public static List<?> rollup(Object parent, Object recipe) {
        require(
                parent instanceof String p && (p.length() == 4 || p.length() == 6),
                "Rollups require a year or month parent");
        String p = (String) parent;
        var range = bounds(p);
        var roll =
                fields(
                        recipe,
                        Set.of("format", "pyarrow", "piece_size", "inputs"),
                        Set.of(),
                        "Invalid rollup recipe fields");
        require(
                ROLLUP_FORMAT.equals(roll.get("format"))
                        && ROLLUP_ARROW.equals(roll.get("pyarrow"))
                        && equalsInt(roll.get("piece_size"), ROLLUP_PIECE_SIZE),
                "Unsupported rollup writer or piece size");
        require(
                roll.get("inputs") instanceof List<?> parts
                        && !parts.isEmpty()
                        && parts.size() <= days(range),
                "Invalid number of rollup inputs");
        var parts = (List<?>) roll.get("inputs");
        var ids = new HashSet<>();
        LocalDate prev = null;
        for (Object child : parts) {
            var part =
                    fields(
                            child,
                            Set.of("period", "sha256", "info_hash"),
                            Set.of(),
                            "Invalid rollup input fields");
            require(
                    part.get("period") instanceof String s
                            && (s.length() == 6 || s.length() == 8)
                            && s.length() > p.length()
                            && s.startsWith(p),
                    "Rollup input must be a subperiod of its parent");
            var dates = bounds(part.get("period"));
            require(
                    prev == null || dates.start.isAfter(prev),
                    "Rollup inputs must be ordered and must not overlap");
            require(
                    matches(HEX64, part.get("sha256"))
                            && matches(HEX40, part.get("info_hash"))
                            && ids.add(part.get("info_hash")),
                    "Invalid or duplicate rollup input identity");
            prev = dates.end;
        }
        return parts;
    }

    private static long days(Period p) {
        return ChronoUnit.DAYS.between(p.start, p.end) + 1;
    }

    public static Map<String, Object> parsePackage(Map<String, Object> a) {
        var loc = fromPath(a.get("path"));
        var range = loc.range;
        var p =
                fields(
                        a.get("payload"),
                        PACKAGE,
                        PACKAGE_OPTIONAL,
                        "Invalid package descriptor fields");
        if (p.containsKey("sha256"))
            require(matches(HEX64, p.get("sha256")), "Invalid package SHA-256");
        var start = date(p.get("start_date"));
        var end = date(p.get("end_date"));
        require(start != null && end != null, "Package dates must use YYYY-MM-DD");
        require(
                start.equals(range.start) && end.equals(range.end),
                "Package start_date and end_date must match the full natural period: "
                        + range.start + ".." + range.end);
        for (String key : List.of("rows", "data_days", "size_bytes"))
            require(
                    integer(p.get(key)) && number(p.get(key)).signum() > 0,
                    "Package statistics must be positive integers: " + key);
        var rows = number(p.get("rows"));
        var dataDays = number(p.get("data_days"));
        if (p.containsKey("instruments")) {
            require(
                    integer(p.get("instruments")) && number(p.get("instruments")).signum() > 0,
                    "Package instruments must be a positive integer");
            require(
                    number(p.get("instruments")).compareTo(rows) <= 0,
                    "Package instrument count exceeds rows");
        }
        require(
                dataDays.compareTo(rows) <= 0
                        && dataDays.compareTo(BigInteger.valueOf(days(range))) <= 0,
                "Package data_days count exceeds its coverage");
        require(
                p.get("daily_rows") instanceof Map<?, ?> counts
                        && !counts.isEmpty()
                        && counts.size() <= days(range),
                "Package daily_rows must map the covered dates to row counts");
        BigInteger total = BigInteger.ZERO;
        int positive = 0;
        var positiveDaily = new LinkedHashMap<String, BigInteger>();
        for (var row : map(p.get("daily_rows")).entrySet()) {
            var d = date(row.getKey());
            Object n = row.getValue();
            require(
                    d != null
                            && !d.isBefore(range.start)
                            && !d.isAfter(range.end)
                            && integer(n)
                            && number(n).signum() >= 0,
                    "Invalid package daily_rows date or count");
            var count = number(n);
            total = total.add(count);
            if (count.signum() > 0) {
                positive++;
                positiveDaily.put(d.toString(), count);
            }
        }
        require(
                positive > 0 && dataDays.equals(BigInteger.valueOf(positive)) && rows.equals(total),
                "Package daily_rows must match its data_days and rows statistics");
        if (p.containsKey("row_date_order")) {
            require(
                    ArchiveRowIndex.ROW_DATE_ORDER_DAILY_ROWS.equals(p.get("row_date_order")),
                    "Unsupported row_date_order: " + p.get("row_date_order"));
        }
        if (p.containsKey("row_date_runs")) {
            var runTotals = validateRowDateRuns(p.get("row_date_runs"), range, rows);
            require(
                    runTotals.equals(positiveDaily),
                    "row_date_runs aggregated counts must match positive daily_rows entries");
        }
        Object hash = null, error = null;
        if (p.containsKey("magnet") || Boolean.TRUE.equals(a.get("required"))) {
            try {
                hash = MagnetParser.parse(p.get("magnet")).identity();
            } catch (IllegalArgumentException exception) {
                error = exception.getMessage();
            }
        }
        if (error != null
                && (Boolean.TRUE.equals(a.get("strict")) || Boolean.TRUE.equals(a.get("required"))))
            throw new IllegalArgumentException("Invalid package magnet: " + error);
        if (p.containsKey("rollup")) {
            require(
                    p.containsKey("sha256") && hash != null,
                    "Rollup package requires a target SHA-256 and magnet");
            for (Object raw : rollup(loc.period, p.get("rollup"))) {
                var part = map(raw);
                var b = bounds(part.get("period"));
                require(
                        !b.end.isBefore(start)
                                && !b.start.isAfter(end)
                                && !part.get("info_hash").equals(hash),
                        "Rollup input conflicts with the advertised parent coverage or identity");
            }
        }
        var result = new LinkedHashMap<>(loc.identity);
        result.put("path", loc.path);
        result.put("period", loc.period);
        result.put("period_kind", range.kind);
        String file = "data/" + loc.path.substring(0, loc.path.length() - 5);
        result.put("file", file);
        result.put("data_file", file);
        result.put("info_hash", hash);
        result.put(
                "magnet_status",
                error != null ? "invalid" : hash == null ? "missing" : "available");
        result.put("magnet_error", error);
        return result;
    }

    public static void root(Object raw) {
        var p =
                fields(
                        raw,
                        Set.of("schema_version", "datasets", "packages"),
                        Set.of(),
                        "Expected version 6 catalog index");
        require(equalsInt(p.get("schema_version"), SCHEMA_VERSION),
                "不支持的目录协议版本：预期 schema_version=" + SCHEMA_VERSION);
        for (String key : List.of("datasets", "packages")) {
            require(
                    p.get(key) instanceof List<?> list
                            && list.size() <= 100000
                            && list.stream().allMatch(String.class::isInstance)
                            && new HashSet<>(list).size() == list.size(),
                    "Invalid or duplicate " + key + " paths in catalog index");
        }
        var scopes = new HashSet<String>();
        for (Object path : (List<?>) p.get("datasets"))
            scopes.add((String) datasetIdentity(path).get("scope"));
        var byScope = new HashMap<String, List<Period>>();
        for (Object path : (List<?>) p.get("packages")) {
            var loc = fromPath(path, scopes);
            String scope = (String) loc.identity.get("scope");
            byScope.computeIfAbsent(scope, ignored -> new ArrayList<>()).add(loc.range);
        }
        for (var entry : byScope.entrySet()) {
            checkNoOverlaps(entry.getValue(), List.of());
        }
    }
}
