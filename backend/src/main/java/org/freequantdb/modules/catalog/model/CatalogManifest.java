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

/** Validation of public v5 manifests. Native libtorrent supplies the decoded v1 identity. */
@Service
public class CatalogManifest {
    private static final Pattern SEGMENT = Pattern.compile("[a-z0-9][a-z0-9_-]{0,63}");
    private static final Pattern PERIOD = Pattern.compile("(?:[0-9]{4}|[0-9]{6}|[0-9]{8})");
    private static final Pattern DATE = Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}");
    private static final Pattern HEX40 = Pattern.compile("[0-9a-f]{40}");
    private static final Pattern HEX64 = Pattern.compile("[0-9a-f]{64}");
    private static final Set<String> DIMENSIONS =
            Set.of("market", "asset", "data_type", "frequency");
    private static final Set<String> DATASET =
            Set.of("schema_version", "name", "fields", "instrument_column", "time_column");
    private static final Set<String> PACKAGE =
            Set.of(
                    "start_date",
                    "end_date",
                    "rows",
                    "instruments",
                    "trading_days",
                    "size_bytes",
                    "daily_rows");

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
        labels(a.get("payload"));
        return true;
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

    public static void validateDataset(String dataset) {
        var parts = dataset.split("/", -1);
        require(parts.length == 3 && Arrays.stream(parts).allMatch(s -> matches(SEGMENT, s)),
                "Dataset scope must be market/asset/data_type/frequency");
    }

    public static Map<String, Object> identity(Object raw) {
        require(raw instanceof String, "Dataset scope must be market/asset/data_type/frequency");
        String scope = (String) raw;
        var parts = scope.split("/", -1);
        require(
                parts.length == 4 && Arrays.stream(parts).allMatch(s -> matches(SEGMENT, s)),
                "Dataset scope must be market/asset/data_type/frequency");
        return Map.of(
                "scope",
                scope,
                "dataset",
                String.join("/", parts[0], parts[1], parts[2]),
                "market",
                parts[0],
                "asset",
                parts[1],
                "data_type",
                parts[2],
                "frequency",
                parts[3]);
    }

    private static Map<String, Object> cliScope(Object raw, boolean dailyDefault) {
        Map<String, Object> result = new LinkedHashMap<>();
        if (raw == null) {
            result.put("dataset", null);
            result.put("frequency", null);
            return result;
        }
        require(raw instanceof String, "Dataset must be a catalog path such as market/asset/data_type/frequency");
        String scope = (String) raw;
        boolean datasetOnly = scope.split("/", -1).length == 3;
        var qualified = identity(datasetOnly ? scope + "/1d" : scope);
        result.put("dataset", qualified.get("dataset"));
        result.put("frequency", datasetOnly && !dailyDefault ? null : qualified.get("frequency"));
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
        require(
                raw instanceof String && ((String) raw).endsWith(".parquet.json"),
                "Expected a Parquet package descriptor path");
        String p = (String) raw;
        var parts = p.split("/", -1);
        var scope = String.join("/", Arrays.copyOfRange(parts, 0, Math.min(parts.length, 4)));
        identity(scope);
        String name = parts[parts.length - 1];
        var loc = location(scope, name.substring(0, name.length() - 13));
        require(loc.path.equals(p), "Noncanonical Parquet package descriptor path");
        return loc;
    }

    private static Map<String, Object> datasetIdentity(Object path) {
        require(
                path instanceof String && ((String) path).endsWith("/index.json"),
                "Expected a dataset index path");
        String p = (String) path;
        return identity(p.substring(0, p.length() - 11));
    }

    public static void labels(Object value) {
        var input =
                fields(
                        value,
                        Set.of(),
                        DIMENSIONS,
                        "Catalog labels must use market, asset, data_type or frequency");
        for (var e : input.entrySet())
            require(
                    e.getValue() instanceof Map<?, ?> m
                            && m.entrySet().stream()
                                    .allMatch(
                                            p ->
                                                    matches(SEGMENT, p.getKey())
                                                            && label(p.getValue())),
                    "Catalog " + e.getKey() + " labels must map scope codes to display strings");
    }

    public static Map<String, Object> dataset(Object path, Object payload) {
        var id = new LinkedHashMap<>(datasetIdentity(path));
        var d =
                fields(
                        payload,
                        DATASET,
                        Set.of("kind", "labels", "period_states", "provided_range"),
                        "Invalid dataset descriptor fields");
        require(equalsInt(d.get("schema_version"), 5), "Unsupported dataset descriptor version");
        require(
                d.get("fields") instanceof List<?> cols
                        && !cols.isEmpty()
                        && cols.stream().allMatch(CatalogManifest::label)
                        && new HashSet<>(cols).size() == cols.size(),
                "Dataset fields must be a list of distinct column names");
        var cols = (List<?>) d.get("fields");
        require(label(d.get("name")), "Dataset must have a display name");
        if (d.containsKey("labels"))
            require(
                    d.get("labels") instanceof Map<?, ?> m
                            && DIMENSIONS.containsAll(m.keySet())
                            && m.values().stream().allMatch(CatalogManifest::label),
                    "Dataset labels must map market, asset, data_type or frequency to display"
                            + " strings");
        require(
                cols.contains(d.get("instrument_column"))
                        && cols.contains(d.get("time_column"))
                        && !Objects.equals(d.get("instrument_column"), d.get("time_column")),
                "Dataset instrument and time columns must name distinct fields");
        if (d.containsKey("kind"))
            require(
                    "market".equals(d.get("kind")) || "event".equals(d.get("kind")),
                    "Dataset kind must be market or event");
        LocalDate start = null, end = null;
        if (d.containsKey("provided_range")) {
            var b =
                    fields(
                            d.get("provided_range"),
                            Set.of("start_date", "end_date"),
                            Set.of(),
                            "Invalid dataset provided_range");
            start = date(b.get("start_date"));
            end = date(b.get("end_date"));
            require(
                    start != null && end != null && !start.isAfter(end),
                    "Invalid dataset provided_range");
        }
        if (d.containsKey("period_states")) {
            require(
                    d.get("period_states") instanceof Map<?, ?>,
                    "Dataset period_states must map dates to publication states");
            for (var e : map(d.get("period_states")).entrySet()) {
                var day = date(e.getKey());
                require(
                        day != null && "empty".equals(e.getValue()),
                        "Invalid dataset period_states date or publication state");
                require(
                        start == null || (!day.isBefore(start) && !day.isAfter(end)),
                        "Dataset period state falls outside provided_range");
            }
        }
        id.put("path", path);
        return id;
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
                        Set.of("magnet", "sha256", "rollup"),
                        "Invalid package descriptor fields");
        if (p.containsKey("sha256"))
            require(matches(HEX64, p.get("sha256")), "Invalid package SHA-256");
        var start = date(p.get("start_date"));
        var end = date(p.get("end_date"));
        require(start != null && end != null, "Package dates must use YYYY-MM-DD");
        require(
                !start.isBefore(range.start) && !start.isAfter(end) && !end.isAfter(range.end),
                "Package coverage falls outside its path period");
        for (String key : List.of("rows", "instruments", "trading_days", "size_bytes"))
            require(
                    integer(p.get(key)) && number(p.get(key)).signum() > 0,
                    "Package statistics must be positive integers");
        var rows = number(p.get("rows"));
        var trading = number(p.get("trading_days"));
        require(
                number(p.get("instruments")).compareTo(rows) <= 0
                        && trading.compareTo(rows) <= 0
                        && trading.compareTo(
                                        BigInteger.valueOf(ChronoUnit.DAYS.between(start, end) + 1))
                                <= 0,
                "Package instrument or trading-day count exceeds its coverage");
        require(
                p.get("daily_rows") instanceof Map<?, ?> counts
                        && !counts.isEmpty()
                        && counts.size() <= days(range),
                "Package daily_rows must map the covered dates to row counts");
        BigInteger total = BigInteger.ZERO;
        int positive = 0;
        LocalDate first = null, last = null;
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
                if (first == null || d.isBefore(first)) first = d;
                if (last == null || d.isAfter(last)) last = d;
            }
        }
        require(
                trading.equals(BigInteger.valueOf(positive))
                        && start.equals(first)
                        && end.equals(last)
                        && rows.equals(total),
                "Package daily_rows must match its positive-date coverage and row statistics");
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
                        "Expected version 5 catalog index");
        require(equalsInt(p.get("schema_version"), 5), "Expected version 5 catalog index");
        for (String key : List.of("datasets", "packages")) {
            require(
                    p.get(key) instanceof List<?> list
                            && list.size() <= 100000
                            && list.stream().allMatch(String.class::isInstance)
                            && new HashSet<>(list).size() == list.size(),
                    "Invalid or duplicate " + key + " paths in catalog index");
        }
        var scopes = new HashSet<>();
        for (Object path : (List<?>) p.get("datasets"))
            scopes.add(datasetIdentity(path).get("scope"));
        for (Object path : (List<?>) p.get("packages"))
            require(
                    scopes.contains(fromPath(path).identity.get("scope")),
                    "Package references an unlisted dataset: " + path);
    }
}
