package org.freequantdb.modules.catalog.service;

import java.time.LocalDate;
import java.time.YearMonth;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.stereotype.Service;

/** Coverage and download state for the years, months and days in one dataset dialog. */
@Service
public class CoverageService {
    private static final List<String> DOWNLOAD_PRIORITY = List.of("downloading", "revision", "missing", "ready");
    private static final String YEAR_RANGE_ERROR = "年份范围应为连续的 1 至 100 年。";

    public Map<String, Object> calculate(Map<String, Object> index, List<Map<String, Object>> packages,
            String dataDir, LocalDate today, Integer firstYear, Integer lastYear, Integer year, Integer month) {
        return prepare(index, packages, dataDir, today).calculate(firstYear, lastYear, year, month);
    }

    /** Reuse this instance for all dialog windows on the same snapshot, dataset and service date. */
    public Prepared prepare(Map<String, Object> index, List<Map<String, Object>> packages,
            String dataDir, LocalDate today) {
        return new Prepared(index, packages, dataDir, today);
    }

    public static final class Prepared {
        private final String dataDir;
        private final LocalDate today;
        private final Object scope;
        private final boolean eventDataset;
        private final Coverage coverage;
        private final Map<String, Integer> declaredMonths = new HashMap<>();
        private final String firstDeclaredYear;
        private final String lastDeclaredYear;
        private final String latestLocal;
        private final String latestPackage;

        private Prepared(Map<String, Object> index, List<Map<String, Object>> packages,
                String dataDir, LocalDate today) {
            this.dataDir = dataDir;
            this.today = today;
            scope = index.get("scope");
            eventDataset = "event".equals(index.get("kind"));
            Map<String, Object> rawStates = fields(index, "period_states");
            Map<String, String> provided = fields(index, "provided_range");
            String cutoff = today.toString();
            String start = provided.getOrDefault("start_date", "0001-01-01");
            String end = provided.getOrDefault("end_date", "9999-12-31");
            Map<String, Integer> expandedZeros = new HashMap<>();
            List<String> stateDates = new ArrayList<>();
            for (var e : rawStates.entrySet()) {
                if (isZero(e.getValue())) {
                    String k = e.getKey();
                    if (k.length() == 4 || k.length() == 6 || k.length() == 8) {
                        expandedZeros.put(k, 0);
                        var p = org.freequantdb.modules.catalog.model.CatalogManifest.bounds(k);
                        stateDates.add(p.start().toString());
                        stateDates.add(p.end().toString());
                    } else if (k.length() == 10) {
                        expandedZeros.put(k.replace("-", ""), 0);
                        stateDates.add(k);
                    }
                }
            }
            coverage = new Coverage(Map.copyOf(expandedZeros), start, end, cutoff);
            String earliest = null;
            String latest = null;
            String local = null;
            String published = null;
            List<String> dates = new ArrayList<>(stateDates);
            dates.addAll(provided.values());
            for (String date : dates) {
                earliest = earlier(earliest, date);
                latest = later(latest, date);
                declaredMonths.merge(date.substring(0, 4), monthOf(date), Integer::max);
            }
            for (int position = 0; position < packages.size(); position++) {
                var p = packages.get(position);
                String from = (String) p.get("start_date");
                String until = (String) p.get("end_date");
                String period = (String) p.get("period");
                earliest = earlier(earliest, from);
                published = later(published, until);
                declaredMonths.merge(period.substring(0, 4), monthOf(until), Integer::max);
                String download = downloadStatus(p);
                if ("ready".equals(download)) {
                    Map<String, String> observed = fields(p, "observed");
                    String actualEnd = observed.get("end_date");
                    local = later(local, actualEnd == null || actualEnd.isEmpty() ? until : actualEnd);
                }
                coverage.addPackage(p, position, period, download, from.compareTo(cutoff) <= 0);
            }
            latest = later(latest, published);
            firstDeclaredYear = earliest == null ? null : earliest.substring(0, 4);
            lastDeclaredYear = latest == null ? null : latest.substring(0, 4);
            latestLocal = local;
            latestPackage = published;
        }

        public Map<String, Object> calculate(Integer firstYear, Integer lastYear, Integer year, Integer month) {
            return calculate(firstYear, lastYear, year, month, List.of());
        }

        public Map<String, Object> calculate(Integer firstYear, Integer lastYear, Integer year, Integer month,
                                             List<Activity> changes) {
            validate(firstYear, 9999, "起始年份");
            validate(lastYear, 9999, "结束年份");
            validate(year, 9999, "选中年份");
            validate(month, 12, "选中月份");
            if (firstYear != null && lastYear != null && firstYear > lastYear) {
                throw new IllegalArgumentException(YEAR_RANGE_ERROR);
            }
            int current = today.getYear();
            int last = lastYear == null ? current : Math.min(lastYear, current);
            int first = firstYear == null ? Math.max(1, last - 9) : Math.min(firstYear, current);
            if (last - first >= 100) {
                throw new IllegalArgumentException(YEAR_RANGE_ERROR);
            }
            int focus = year == null ? last : Math.min(year, current);
            if (focus < first || focus > last) {
                throw new IllegalArgumentException("选中年份应在显示范围内。");
            }

            String focusYear = yearText(focus);
            int lastMonth = focus == current ? today.getMonthValue() : 12;
            int defaultMonth = focus == current ? lastMonth : declaredMonths.getOrDefault(focusYear, 1);
            int selectedMonth = month == null ? defaultMonth : Math.min(month, lastMonth);
            YearMonth selected = YearMonth.of(focus, selectedMonth);
            var overlay = Overlay.of(changes);
            List<Map<String, Object>> years = new ArrayList<>();
            List<Map<String, Object>> months = new ArrayList<>();
            List<Map<String, Object>> days = new ArrayList<>();
            for (int n = first; n <= last; n++) {
                years.add(coverage.year(n, overlay).detail());
            }
            for (int n = 1; n <= lastMonth; n++) {
                YearMonth ym = YearMonth.of(focus, n);
                months.add(coverage.month(ym, overlay).detail());
            }
            for (int n = 1; n <= selected.lengthOfMonth(); n++) {
                LocalDate date = selected.atDay(n);
                days.add(coverage.day(date.toString()).asResult(date.format(DateTimeFormatter.BASIC_ISO_DATE), overlay));
            }
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("today", today.toString());
            result.put("data_dir", dataDir);
            result.put("scope", scope);
            result.put("event_dataset", eventDataset);
            result.put("first_year", firstDeclaredYear);
            result.put("last_year", lastDeclaredYear);
            result.put("window_start", yearText(first));
            result.put("window_end", yearText(last));
            result.put("year", focusYear);
            result.put("month", selected.toString().substring(5));
            result.put("latest_local", latestLocal);
            result.put("latest_published", latestPackage);
            result.put("years", years);
            result.put("months", months);
            result.put("days", days);
            return result;
        }

        public Map<String, Object> timeline() {
            return timeline(List.of());
        }

        public Map<String, Object> timeline(List<Activity> changes) {
            var overlay = Overlay.of(changes);
            int current = today.getYear();
            int first = firstDeclaredYear == null ? current : Math.max(current - 99, Integer.parseInt(firstDeclaredYear));
            List<Map<String, Object>> years = new ArrayList<>();
            for (int y = first; y < current; y++) {
                years.add(coverage.year(y, overlay).tile());
            }
            List<Map<String, Object>> months = new ArrayList<>();
            for (int m = 1; m < today.getMonthValue(); m++) {
                months.add(coverage.month(YearMonth.of(current, m), overlay).tile());
            }
            List<Map<String, Object>> days = new ArrayList<>();
            for (int n = 1; n <= today.getDayOfMonth(); n++) {
                LocalDate day = today.withDayOfMonth(n);
                boolean inRange = !day.isBefore(coverage.start) && !day.isAfter(coverage.end);
                String state = inRange ? coverage.day(day.toString()).status(overlay) : "no_data";
                days.add(tile(day.format(DateTimeFormatter.BASIC_ISO_DATE), state, "revision".equals(state)));
            }
            return Map.of("year", years, "month", months, "day", days);
        }
    }

    private static void validate(Integer n, int max, String label) {
        if (n != null && (n < 1 || n > max)) {
            throw new IllegalArgumentException("无效的" + label + "。");
        }
    }

    private static String yearText(int year) {
        return LocalDate.of(year, 1, 1).toString().substring(0, 4);
    }

    private static int monthOf(String isoDate) {
        return Integer.parseInt(isoDate, 5, 7, 10);
    }

    private static String earlier(String a, String b) {
        return b == null || (a != null && a.compareTo(b) <= 0) ? a : b;
    }

    private static String later(String a, String b) {
        return b == null || (a != null && a.compareTo(b) >= 0) ? a : b;
    }

    @SuppressWarnings("unchecked") // Dataset declarations and package inspection rows are JSON objects.
    private static <T> Map<String, T> fields(Map<String, Object> row, String name) {
        return row.get(name) == null ? Map.of() : (Map<String, T>) row.get(name);
    }

    public static String downloadStatus(Map<String, Object> row) {
        if ("available".equals(row.get("local_status"))) return "ready";
        if (!"available".equals(row.get("magnet_status"))) return null;
        if ("downloading".equals(fields(row, "task").get("status"))) return "downloading";
        return "new_version".equals(row.get("local_status")) ? "revision" : "missing";
    }

    public record Activity(int position, String period, String previousStatus, String status, String download,
                           boolean started, Map<?, ?> daily) {}

    /** A live transfer can change a few colors without invalidating every date in the snapshot. */
    private static final class Overlay {
        private static final Overlay NONE = new Overlay(List.of());
        private final Map<Integer, Activity> positions = new HashMap<>();
        private final Map<String, List<Activity>> counts = new HashMap<>();
        private final Set<String> years = new HashSet<>();

        private Overlay(List<Activity> changes) {
            for (Activity change : changes) {
                positions.put(change.position(), change);
                years.add(change.period().substring(0, 4));
                for (var date : change.daily().keySet()) years.add(((String) date).substring(0, 4));
                if (!change.started() || java.util.Objects.equals(change.previousStatus(), change.status())) continue;
                for (int size = 4; size <= Math.min(6, change.period().length()); size += 2) {
                    counts.computeIfAbsent(change.period().substring(0, size), ignored -> new ArrayList<>()).add(change);
                }
            }
        }

        static Overlay of(List<Activity> changes) { return changes.isEmpty() ? NONE : new Overlay(changes); }

        boolean affects(String period) { return years.contains(period.substring(0, 4)); }

        String download(int position, String original) {
            if (positions.isEmpty()) return original;
            var change = positions.get(position);
            return change == null ? original : change.download();
        }

        Map<String, Integer> counts(String period, Map<String, Integer> original) {
            var changes = counts.get(period);
            if (changes == null) return original;
            var current = new LinkedHashMap<>(original);
            for (var change : changes) {
                current.computeIfPresent(change.previousStatus(), (ignored, size) -> size <= 1 ? null : size - 1);
                current.merge(change.status(), 1, Integer::sum);
            }
            return current;
        }
    }

    private record Day(int position, int specificity, Long rows, String download, String path) {
        static final Day EMPTY = new Day(-1, 0, 0L, null, null);
        static final Day UNKNOWN = new Day(-1, 0, null, null, null);

        private String status(Overlay overlay) {
            if (rows == null) return "no_data";
            if (rows == 0) return "empty";
            String transfer = overlay.download(position, download);
            return transfer == null ? "no_data" : transfer;
        }

        Map<String, Object> asResult(String period, Overlay overlay) {
            String state = status(overlay);
            boolean hasData = !"empty".equals(state) && !"no_data".equals(state);
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("period", period);
            row.put("rows", "no_data".equals(state) ? null : rows);
            row.put("data_status", hasData ? "data" : state);
            row.put("download_status", hasData ? state : null);
            if (hasData) row.put("path", path);
            return row;
        }
    }

    private record Archive(int position, String status, long rows) {}
    private record Revision(int position, String download, String path) {}

    private static Map<String, Object> tile(String period, String status, boolean revision) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("period", period);
        result.put("status", status);
        if (revision) result.put("revision", true);
        return result;
    }

    private record Bucket(Map<String, Object> detail, boolean containsRevision) {
        Map<String, Object> tile() {
            String status = (String) detail.get("archive_status");
            boolean revision = "revision".equals(status) || (status == null && containsRevision);
            return CoverageService.tile((String) detail.get("period"), status, revision);
        }
    }

    private static boolean isZero(Object v) {
        if (v instanceof Number n) return n.longValue() == 0L;
        return "empty".equals(v);
    }

    /** Request-local declarations. In v6 active packages are disjoint; specificity tie-breaker kept only defensively. */
    private static final class Coverage {
        private final Map<String, Integer> states;
        private final LocalDate start;
        private final LocalDate end;
        private final String first;
        private final String last;
        private final String cutoff;
        private final Map<String, Day> records = new HashMap<>();
        private final Map<String, Map<String, Integer>> counts = new HashMap<>();
        private final Map<String, Map<String, Integer>> kinds = new HashMap<>();
        private final Map<String, List<Revision>> revisions = new HashMap<>();
        private final Map<String, Archive> nativeArchives = new HashMap<>();
        private final Map<String, Archive> monthsInYears = new HashMap<>();
        private final Map<String, Bucket> buckets = new ConcurrentHashMap<>();

        Coverage(Map<String, Integer> states, String first, String last, String cutoff) {
            this.states = states;
            this.first = first;
            this.last = last;
            this.start = LocalDate.parse(first);
            // Keep all declared days for the dialog while counting coverage only through the service date.
            this.end = LocalDate.parse(earlier(last, cutoff));
            this.cutoff = cutoff;
        }

        private boolean isConfirmedZero(String isoDate) {
            String compact = isoDate.replace("-", "");
            return states.containsKey(compact)
                    || states.containsKey(compact.substring(0, 6))
                    || states.containsKey(compact.substring(0, 4));
        }

        void addPackage(Map<String, Object> p, int position, String period, String download, boolean started) {
            String path = (String) p.get("path");
            Map<String, Number> daily = fields(p, "daily_rows");
            boolean revision = started && ("revision".equals(download)
                    || ("downloading".equals(download) && "new_version".equals(p.get("local_status"))));
            Set<String> revisedPeriods = revision ? new LinkedHashSet<>() : Set.of();
            if (revision) revisedPeriods.add(period.substring(0, 4));
            for (var entry : daily.entrySet()) {
                String date = entry.getKey();
                Long rows = entry.getValue() == null ? null : entry.getValue().longValue();
                if (revision && rows != null && rows > 0 && date.compareTo(cutoff) <= 0) {
                    revisedPeriods.add(date.substring(0, 7).replace("-", ""));
                }
                if (date.compareTo(first) < 0 || date.compareTo(last) > 0) continue;
                Day old = records.get(date);
                // A day outranks a month, which outranks a year. Equal specificity keeps the last declaration.
                if (old == null || old.specificity() <= period.length()) {
                    records.put(date, new Day(position, period.length(), rows, download, path));
                }
            }
            if (started) {
                for (int len = 4; len <= Math.min(period.length(), 6); len += 2) {
                    String key = period.substring(0, len);
                    counts.computeIfAbsent(key, ignored -> new LinkedHashMap<>())
                            .merge((String) p.get("status"), 1, Integer::sum);
                    kinds.computeIfAbsent(key, ignored -> new LinkedHashMap<>())
                            .merge((String) p.get("period_kind"), 1, Integer::sum);
                }
                for (String revised : revisedPeriods) {
                    revisions.computeIfAbsent(revised, ignored -> new ArrayList<>()).add(new Revision(position, download, path));
                }
            }
            if (download != null && (period.length() == 4 || period.length() == 6)) {
                addArchive(position, period, download, daily);
            }
        }

        private void addArchive(int position, String period, String status, Map<String, Number> daily) {
            int year = Integer.parseInt(period.substring(0, 4));
            boolean annual = period.length() == 4;
            YearMonth ym = YearMonth.of(year, annual ? 1 : Integer.parseInt(period.substring(4)));
            LocalDate until = annual ? LocalDate.of(year, 12, 31) : ym.atEndOfMonth();
            if (until.toString().compareTo(cutoff) >= 0) return;
            LocalDate from = ym.atDay(1).isBefore(start) ? start : ym.atDay(1);
            if (until.isAfter(end)) until = end;
            long total = 0;
            long[] byMonth = new long[13];
            boolean[] monthHasGap = new boolean[13];
            boolean complete = true;
            for (LocalDate d = from; !d.isAfter(until); d = d.plusDays(1)) {
                String key = d.toString();
                Number value = daily.get(key);
                if (value == null) {
                    if (!isConfirmedZero(key)) {
                        complete = false;
                        monthHasGap[d.getMonthValue()] = true;
                    }
                } else {
                    total += value.longValue();
                    byMonth[d.getMonthValue()] += value.longValue();
                }
            }
            if (total == 0) return;
            if (complete) nativeArchives.put(period, new Archive(position, status, total));
            if (annual) {
                for (int m = 1; m <= 12; m++) {
                    if (!monthHasGap[m] && byMonth[m] > 0) {
                        String key = YearMonth.of(year, m).toString().replace("-", "");
                        monthsInYears.put(key, new Archive(position, status, byMonth[m]));
                    }
                }
            }
        }

        Day day(String isoDate) {
            Day declared = records.get(isoDate);
            if (declared != null) return declared;
            return isConfirmedZero(isoDate) ? Day.EMPTY : Day.UNKNOWN;
        }

        Bucket year(int y, Overlay overlay) {
            String key = yearText(y);
            if (overlay.affects(key)) return buildBucket(key, LocalDate.of(y, 1, 1), LocalDate.of(y, 12, 31), overlay);
            return buckets.computeIfAbsent(key,
                    period -> buildBucket(period, LocalDate.of(y, 1, 1), LocalDate.of(y, 12, 31), Overlay.NONE));
        }

        Bucket month(YearMonth ym, Overlay overlay) {
            String key = ym.toString().replace("-", "");
            if (overlay.affects(key)) return buildBucket(key, ym.atDay(1), ym.atEndOfMonth(), overlay);
            return buckets.computeIfAbsent(key, period -> buildBucket(period, ym.atDay(1), ym.atEndOfMonth(), Overlay.NONE));
        }

        private Bucket buildBucket(String period, LocalDate from, LocalDate until, Overlay overlay) {
            LocalDate lower = from.isBefore(start) ? start : from;
            LocalDate upper = until.isAfter(end) ? end : until;
            Map<String, Integer> tally = new HashMap<>();
            long rows = 0;
            int dataDays = 0;
            for (LocalDate d = lower; !d.isAfter(upper); d = d.plusDays(1)) {
                Day day = day(d.toString());
                String status = day.status(overlay);
                tally.merge(status, 1, Integer::sum);
                if (!"no_data".equals(status) && !"empty".equals(status)) {
                    dataDays++;
                    rows += day.rows();
                }
            }
            int empty = tally.getOrDefault("empty", 0);
            int missing = tally.getOrDefault("no_data", 0);
            boolean declared = (dataDays > 0 || empty > 0) && missing == 0;
            boolean closed = until.toString().compareTo(cutoff) < 0;
            String download = DOWNLOAD_PRIORITY.stream().filter(tally::containsKey).findFirst().orElse(null);
            Archive archive = closed ? nativeArchives.getOrDefault(period, monthsInYears.get(period)) : null;
            String archiveStatus = null;
            Long archiveRows = null;
            if (closed) {
                if (empty > 0 && dataDays == 0 && missing == 0) {
                    archiveStatus = "empty";
                    archiveRows = 0L;
                } else if (archive != null) {
                    archiveStatus = overlay.download(archive.position(), archive.status());
                    archiveRows = archive.rows();
                } else if (dataDays == 0) {
                    archiveStatus = "no_data";
                }
            }
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("period", period);
            row.put("counts", Collections.unmodifiableMap(overlay.counts(period, counts.getOrDefault(period, Map.of()))));
            row.put("rows", dataDays > 0 || declared ? rows : null);
            row.put("data_status", dataDays > 0 ? "data" : declared ? "empty" : "no_data");
            row.put("download_status", download);
            row.put("archive_status", archiveStatus);
            row.put("archive_rows", archiveRows);
            row.put("complete", declared && closed);
            row.put("data_days", dataDays);
            row.put("empty_days", empty);
            row.put("missing_days", missing);
            if (kinds.containsKey(period)) row.put("kinds", Collections.unmodifiableMap(kinds.get(period)));
            if (revisions.containsKey(period)) {
                var paths = revisions.get(period).stream()
                        .filter(revision -> "revision".equals(overlay.download(revision.position(), revision.download())))
                        .map(Revision::path).toList();
                if (!paths.isEmpty()) row.put("revision_paths", paths);
            }
            return new Bucket(Collections.unmodifiableMap(row), tally.containsKey("revision"));
        }
    }
}
