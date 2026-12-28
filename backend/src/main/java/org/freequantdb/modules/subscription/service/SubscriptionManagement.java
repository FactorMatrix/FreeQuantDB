package org.freequantdb.modules.subscription.service;

import org.freequantdb.modules.catalog.service.ScopeBounds;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.springframework.stereotype.Service;

@Service
public class SubscriptionManagement {
    private static final int DEFAULT_INTERVAL = 3 * 60 * 60;
    private static final List<String> SELECTION = List.of(
            "dataset", "frequency", "source", "download", "start_date", "end_date",
            "year", "month", "granularity", "allow_daily_fallback");
    private static final List<String> OUTCOME = List.of("last_check", "last_result", "last_error");
    private static final Set<String> SCHEDULE = Set.of("interval", "at", "timezone", "enabled");
    private static final List<String> SCOPED = List.of(
            "dataset", "frequency", "start_date", "end_date", "year", "month", "granularity", "allow_daily_fallback");
    private static final Set<String> GRANULARITIES = Set.of("auto", "day", "month", "year");
    private static final Set<String> TIMEZONES = ZoneId.getAvailableZoneIds();
    private static final Pattern LOCAL_TIME = Pattern.compile(
            "T?([0-9]{2})(?:(:?)([0-9]{2})(?:\\2([0-9]{2}))?)?(?:[.,]([0-9]+))?");

    record Selection(String id, String lookupFrequency, Map<String,Object> body) {}
    record Configuration(Map<String,Object> body, double nextRun, boolean resetSelection, boolean resume) {}
    record Download(String id, int offset, Map<String,Object> body) {}
    record Checks(int count, List<Download> downloads) {}
    public record Inputs(List<String> resumed, List<Map<String,Object>> downloads, Set<String> jobs) {}
    public record Schedule(Double wakeAt, List<Map<String,Object>> finished,
                           Map<String,List<Map<String,Object>>> batches) {}

    List<String> enabledIds(List<Map<String,Object>> rows) {
        return rows.stream().filter(row -> enabled(fields(row.get("body"))))
                .map(row -> (String)row.get("id")).toList();
    }

    boolean ownsJob(List<Map<String,Object>> rows, String id) {
        return rows.stream().anyMatch(row -> id.equals(fields(row.get("body")).get("running_job")));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> fields(Object value) {
        return value == null ? Map.of() : (Map<String, Object>) value;
    }

    private static double number(Object value) {
        return ((Number) value).doubleValue();
    }

    private static boolean enabled(Map<String, Object> body) {
        return Boolean.TRUE.equals(body.getOrDefault("enabled", true));
    }

    private static boolean downloads(Map<String, Object> body) {
        return Boolean.TRUE.equals(body.get("download"))
                && ((body.get("scope") instanceof String s && !s.isEmpty())
                        || (body.get("dataset") instanceof String name && !name.isEmpty()));
    }

    Selection select(Map<String, Object> options) {
        Map<String, Object> body = new LinkedHashMap<>();
        options.forEach((key, value) -> {
            if ("scope".equals(key) || SELECTION.contains(key) || SCHEDULE.contains(key)) body.put(key, value);
        });
        if (!body.containsKey("enabled")) body.put("enabled", true);
        if (!body.containsKey("download")) body.put("download", false);
        if (!(body.get("enabled") instanceof Boolean) || !(body.get("download") instanceof Boolean)) {
            throw new IllegalArgumentException("Subscription enabled and download settings must be boolean");
        }
        if (body.get("scope") instanceof String rawScope && !rawScope.isBlank()) {
            String valid = org.freequantdb.modules.catalog.model.CatalogManifest.validateScope(rawScope);
            body.put("scope", valid);
            ScopeBounds.resolve(body);
            Object granularity = body.get("granularity");
            if ((granularity != null && !GRANULARITIES.contains(granularity))
                    || !(body.getOrDefault("allow_daily_fallback", false) instanceof Boolean)) {
                throw new IllegalArgumentException("Invalid download granularity or daily fallback option");
            }
            return new Selection(valid, null, body);
        }
        Object dataset = body.get("dataset");
        if (dataset != null && !(dataset instanceof String)) {
            throw new IllegalArgumentException("A subscription requires a dataset scope");
        }
        if (dataset == null || "".equals(dataset)) {
            SCOPED.forEach(body::remove);
            body.put("download", false);
            return new Selection("catalog", null, body);
        }
        Object frequency = body.get("frequency");
        if (frequency == null) {
            return new Selection(null, (String) dataset, body);
        }
        if (!(frequency instanceof String name) || name.isBlank() || name.contains("/"))
            throw new IllegalArgumentException("Invalid subscription frequency");
        ScopeBounds.resolve(body);
        Object granularity = body.get("granularity");
        if ((granularity != null && !GRANULARITIES.contains(granularity))
                || !(body.getOrDefault("allow_daily_fallback", false) instanceof Boolean)) {
            throw new IllegalArgumentException("Invalid download granularity or daily fallback option");
        }
        String valid = org.freequantdb.modules.catalog.model.CatalogManifest.validateScope(
                name.isEmpty() ? dataset : dataset + "/" + name);
        body.put("scope", valid);
        return new Selection(valid, null, body);
    }

    public Inputs inputs(List<Map<String,Object>> rows, Set<String> pending) {
        List<String> resumed = new ArrayList<>();
        List<Map<String, Object>> downloads = new ArrayList<>();
        Set<String> jobs = new LinkedHashSet<>();
        for (Map<String, Object> row : rows) {
            Map<String, Object> body = fields(row.get("body"));
            if (!enabled(body)) continue;
            if (pending.contains(row.get("id"))) {
                resumed.add((String)row.get("id"));
                if (downloads(body)) downloads.add(body);
            }
            if (body.get("running_job") instanceof String job && !job.isEmpty()) jobs.add(job);
        }
        return new Inputs(resumed, downloads, jobs);
    }

    Map<String, Object> current(Map<String, Object> row, Object generation) {
        Map<String, Object> body = fields(row.get("body"));
        return !body.isEmpty() && enabled(body) && Objects.equals(body.get("generation"), generation)
                ? body : null;
    }

    Checks check(List<Map<String,Object>> rows, Map<String,Object> generations, boolean download) {
        List<Download> downloads = new ArrayList<>();
        int count = 0;
        for (Map<String, Object> row : rows) {
            String identity = (String)row.get("id");
            Map<String, Object> body = current(row, generations.get(identity));
            if (body == null) continue;
            int offset = count++;
            if (download && downloads(body)) {
                downloads.add(new Download(identity, offset, body));
            }
        }
        return new Checks(count, downloads);
    }

    private static long interval(Map<String, Object> body) {
        Object value = body.getOrDefault("interval", DEFAULT_INTERVAL);
        try {
            long seconds;
            if (value instanceof Number number) {
                seconds = number.longValue();
                if (number.doubleValue() != seconds) {
                    throw new NumberFormatException();
                }
            } else {
                String text = ((String) value).strip();
                if (!text.matches("[+-]?\\d(?:_?\\d)*")) {
                    throw new NumberFormatException();
                }
                seconds = Long.parseLong(text.replace("_", ""));
            }
            if (seconds >= 10) {
                return seconds;
            }
        } catch (ClassCastException | NumberFormatException | NullPointerException ignored) {
            // All unsupported values use the same validation error.
        }
        throw new IllegalArgumentException("Subscription interval must be an integer of at least 10 seconds");
    }

    private static int digits(Matcher parsed, int group) {
        return parsed.group(group) == null ? 0 : Integer.parseInt(parsed.group(group));
    }

    private static LocalTime clock(Map<String, Object> body) {
        Matcher parsed = LOCAL_TIME.matcher((String) body.get("at"));
        if (!parsed.matches()) {
            throw new DateTimeException("Expected an ISO local time");
        }
        String fraction = parsed.group(5);
        int nanos = fraction == null ? 0 : Integer.parseInt((fraction + "000000").substring(0, 6)) * 1000;
        return LocalTime.of(digits(parsed, 1), digits(parsed, 3), digits(parsed, 4), nanos);
    }

    private static ZoneId zone(Map<String, Object> body) {
        String name = (String) body.getOrDefault("timezone", "UTC");
        if (!TIMEZONES.contains(name)) {
            throw new DateTimeException("Expected an IANA time zone");
        }
        return ZoneId.of(name);
    }

    private static double next(Map<String, Object> body, double timestamp) {
        if (body.get("at") == null || "".equals(body.get("at"))) {
            return timestamp + interval(body);
        }
        try {
            ZoneId timezone = zone(body);
            LocalTime wallTime = clock(body);
            LocalDate day = Instant.ofEpochSecond((long) Math.floor(timestamp)).atZone(timezone).toLocalDate();
            // atZone moves a skipped local time forwards and chooses the earlier offset on a fold.
            Instant due = day.atTime(wallTime).atZone(timezone).toInstant();
            double next = due.getEpochSecond() + due.getNano() * 1e-9;
            return next > timestamp ? next
                    : day.plusDays(1).atTime(wallTime).atZone(timezone).toEpochSecond() + wallTime.getNano() * 1e-9;
        } catch (DateTimeException | ClassCastException | NullPointerException error) {
            throw new IllegalArgumentException("Daily subscription requires a local time and valid IANA time zone");
        }
    }

    Configuration configure(Selection selection, Map<?,?> previous, boolean background, double timestamp) {
        Map<String,Object> body = new LinkedHashMap<>(selection.body());
        body.put("interval", interval(body));
        Object at = body.get("at");
        if (Boolean.FALSE.equals(at) || "".equals(at) || (at instanceof Number value && value.doubleValue() == 0)
                || (at instanceof List<?> list && list.isEmpty()) || (at instanceof Map<?, ?> map && map.isEmpty())) {
            body.remove("at");
        }
        double scheduled = next(body, timestamp);
        Object source = body.get("source");
        if (source != null && (!(source instanceof String text) || text.isBlank())) {
            throw new IllegalArgumentException("A catalog source address is required");
        }
        boolean sameScope = !previous.isEmpty()
                && SELECTION.stream().allMatch(key -> Objects.equals(body.get(key), previous.get(key)));
        if (sameScope) {
            for (String key : OUTCOME) {
                if (previous.containsKey(key)) {
                    body.put(key, previous.get(key));
                }
            }
        }
        body.put("generation", UUID.randomUUID().toString().replace("-", ""));
        boolean immediate = background && enabled(body);
        return new Configuration(body, immediate ? timestamp : scheduled, !sameScope, immediate);
    }

    private static void finish(Map<String, Object> body, Map<String, Object> job, String identity) {
        String state = (String) job.get("status");
        Object result = job.get("result");
        Object error = job.get("error");
        if ("complete".equals(state) && "subscription_check".equals(job.get("kind"))) {
            Map<String, Object> summary = fields(result);
            Map<String, Object> outcome = fields(fields(summary.get("subscriptions")).get(identity));
            Map<String, Object> catalog = new LinkedHashMap<>(fields(summary.get("catalog")));
            catalog.put("task_ids", outcome.getOrDefault("task_ids", List.of()));
            result = catalog;
            error = outcome.get("error");
        } else if ("paused".equals(state)) {
            error = "上次目录检查在服务停止时中断。";
        } else if ("cancelled".equals(state)) {
            error = "目录检查已取消。";
        }
        body.put("last_check", job.get("updated_at"));
        body.put("last_result", result);
        body.put("last_error", error);
        body.put("running_job", null);
    }

    public Schedule schedule(List<Map<String,Object>> rows, Map<String,Map<String,Object>> jobs,
                             Set<String> initial, String defaultSource, double timestamp) {
        double wake = Double.POSITIVE_INFINITY;
        List<Map<String, Object>> finished = new ArrayList<>();
        Map<String, List<Map<String, Object>>> batches = new LinkedHashMap<>();
        for (Map<String, Object> row : rows) {
            String identity = (String) row.get("id");
            Map<String, Object> body = new LinkedHashMap<>(fields(row.get("body")));
            if (!enabled(body)) {
                continue;
            }
            double due = number(row.get("next_run"));
            if (body.get("running_job") instanceof String running && !running.isEmpty()) {
                Map<String, Object> job = fields(jobs.get(running));
                if (Objects.equals(job.get("status"), "queued") || Objects.equals(job.get("status"), "running")) {
                    wake = Math.min(wake, timestamp + 1);
                    continue;
                }
                finish(body, job, identity);
                due = next(body, timestamp);
                finished.add(Map.of("id", identity, "body", body, "next_run", due));
            }
            if (!initial.contains(identity) && due > timestamp) {
                wake = Math.min(wake, due);
                continue;
            }
            String source = (String) body.get("source");
            if (source == null || source.isEmpty()) {
                source = defaultSource;
            }
            batches.computeIfAbsent(source, key -> new ArrayList<>())
                    .add(Map.of("id", identity, "body", body, "next_run", next(body, timestamp)));
            wake = Math.min(wake, timestamp + 1);
        }
        return new Schedule(Double.isFinite(wake) ? wake : null, finished, batches);
    }
}
