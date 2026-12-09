package org.freequantdb.core.management;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.springframework.stereotype.Service;

@Service
public class SubscriptionManagement implements ManagementDomain {
    private static final int DEFAULT_INTERVAL = 3 * 60 * 60;
    private static final List<String> SELECTION = List.of(
            "dataset", "frequency", "source", "download", "start_date", "end_date",
            "year", "month", "granularity", "allow_daily_fallback");
    private static final List<String> OUTCOME = List.of("last_check", "last_result", "last_error");
    private static final Set<String> TIMEZONES = ZoneId.getAvailableZoneIds();
    private static final Pattern LOCAL_TIME = Pattern.compile(
            "T?([0-9]{2})(?:(:?)([0-9]{2})(?:\\2([0-9]{2}))?)?(?:[.,]([0-9]+))?");

    @Override
    public Set<String> operations() {
        return Set.of("subscriptions.configure", "subscriptions.next", "subscriptions.schedule");
    }

    @Override
    public Object handle(String operation, Map<String, Object> arguments) {
        return switch (operation) {
            case "subscriptions.configure" -> configure(arguments);
            case "subscriptions.next" -> next(fields(arguments.get("body")), number(arguments.get("timestamp")));
            case "subscriptions.schedule" -> schedule(arguments);
            default -> throw new IllegalArgumentException("Unknown subscription operation: " + operation);
        };
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> fields(Object value) {
        return value == null ? Map.of() : (Map<String, Object>) value;
    }

    private static double number(Object value) {
        return ((Number) value).doubleValue();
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

    private static Map<String, Object> configure(Map<String, Object> args) {
        Map<String, Object> body = new LinkedHashMap<>(fields(args.get("body")));
        body.put("interval", interval(body));
        if (Boolean.FALSE.equals(body.get("at")) || "".equals(body.get("at"))) {
            body.remove("at");
        }
        double timestamp = number(args.get("timestamp"));
        double scheduled = next(body, timestamp);
        Object source = body.get("source");
        if (source != null && (!(source instanceof String text) || text.isBlank())) {
            throw new IllegalArgumentException("A catalog source address is required");
        }
        Map<String, Object> previous = fields(args.get("previous"));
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
        boolean immediate = Boolean.TRUE.equals(args.get("background")) && Boolean.TRUE.equals(body.get("enabled"));
        return Map.of("body", body, "next_run", immediate ? timestamp : scheduled, "reset_selection", !sameScope);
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

    @SuppressWarnings("unchecked")
    private static Map<String, Object> schedule(Map<String, Object> args) {
        double timestamp = number(args.get("timestamp"));
        double wake = Double.POSITIVE_INFINITY;
        Map<String, Object> jobs = fields(args.get("jobs"));
        List<String> initialChecks = (List<String>) args.get("initial_checks");
        Set<String> initial = Set.copyOf(initialChecks);
        List<Map<String, Object>> rows = (List<Map<String, Object>>) args.get("rows");
        List<Map<String, Object>> finished = new ArrayList<>();
        Map<String, List<Map<String, Object>>> batches = new LinkedHashMap<>();
        for (Map<String, Object> row : rows) {
            String identity = (String) row.get("id");
            Map<String, Object> body = new LinkedHashMap<>(fields(row.get("body")));
            if (!Boolean.TRUE.equals(body.getOrDefault("enabled", true))) {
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
                source = (String) args.get("default_source");
            }
            batches.computeIfAbsent(source, key -> new ArrayList<>())
                    .add(Map.of("id", identity, "body", body, "next_run", next(body, timestamp)));
            wake = Math.min(wake, timestamp + 1);
        }
        Map<String, Object> result = new HashMap<>();
        result.put("wake_at", Double.isFinite(wake) ? wake : null);
        result.put("finished", finished);
        result.put("batches", batches);
        return result;
    }
}
