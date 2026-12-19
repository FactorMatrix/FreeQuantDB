package org.freequantdb.modules.catalog.service;

import org.freequantdb.common.SdkOperation;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import org.springframework.stereotype.Service;

/** Decide which configured source operations can be performed by the native adapter. */
@Service
public class SourceManagement {
    private static final List<String> CREDENTIAL_FIELDS = List.of("password", "secret", "token", "credential", "username");

    @SdkOperation("source.lookup")
    public Object sourceLookup(Map<String, Object> args) {
        return lookup(args);
    }

    @SdkOperation("source.configure_fields")
    public Object sourceConfigureFields(Map<String, Object> args) {
        return configureFields(args);
    }

    @SdkOperation("source.configure")
    public Object sourceConfigure(Map<String, Object> args) {
        return configure(args);
    }

    @SdkOperation("source.action")
    public Object sourceAction(Map<String, Object> args) {
        return enabled(args, "background") && !enabled(args, "dry_run");
    }

    @SdkOperation("source.request")
    public Object sourceRequest(Map<String, Object> args) {
        return request(args);
    }

    @SdkOperation("source.rows")
    public Object sourceRows(Map<String, Object> args) {
        return rowsSource(args);
    }

    @SdkOperation("source.verify")
    public Object sourceVerify(Map<String, Object> args) {
        return verify(args);
    }

    @SdkOperation("source.synthetic")
    public Object sourceSynthetic(Map<String, Object> args) {
        return synthetic(args);
    }

    private static boolean enabled(Map<String, Object> args, String key) {
        return Boolean.TRUE.equals(args.get(key));
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> rows(Map<String, Object> args) {
        return (List<Map<String, Object>>) args.get("current");
    }

    private static Map<String, Object> lookup(Map<String, Object> args) {
        return rows(args).stream().filter(source -> source.get("id").equals(args.get("id"))).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unknown upstream source"));
    }

    private static String configureFields(Map<String, Object> args) {
        String id = (String) args.get("id");
        if (id.isEmpty() || id.codePointCount(0, id.length()) > 100) {
            throw new IllegalArgumentException("Adapter id must be 1..100 characters");
        }
        for (Object value : (List<?>) args.get("settings_keys")) {
            if (!(value instanceof String key)) throw new IllegalArgumentException("Adapter settings must have named fields");
            String normalized = key.toLowerCase(Locale.ROOT);
            if (!key.endsWith("_env") && CREDENTIAL_FIELDS.stream().anyMatch(normalized::contains)) {
                throw new IllegalArgumentException("Configure credential environment-variable names, never credential values");
            }
        }
        return id;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> configure(Map<String, Object> args) {
        if (enabled(args, "real") && enabled(args, "allow_real") && !enabled(args, "authorized")) {
            throw new IllegalArgumentException("Enabling a real upstream requires explicit authorize_real=True");
        }
        Map<String, Object> item = (Map<String, Object>) args.get("item");
        List<Map<String, Object>> result = new ArrayList<>();
        for (Map<String, Object> row : rows(args)) {
            if (!row.get("id").equals(item.get("id"))) result.add(row);
        }
        result.add(item);
        return result;
    }

    private static List<String> datesIn(Object source, String first, String last) {
        return ((List<?>) source).stream().map(String.class::cast)
                .filter(day -> day.compareTo(first) >= 0 && day.compareTo(last) <= 0).toList();
    }

    private static Map<String, Object> request(Map<String, Object> args) {
        if (!((List<?>) args.get("frequencies")).contains(args.get("frequency"))) {
            throw new IllegalArgumentException("Unsupported source frequency");
        }
        long version = ((Number) args.get("version")).longValue();
        if (version < 1) throw new IllegalArgumentException("Version must be positive");
        ScopeBounds.Bounds bounds;
        try {
            bounds = ScopeBounds.resolve(args);
        } catch (IllegalArgumentException error) {
            if ("start_date must not exceed end_date".equals(error.getMessage())) {
                throw new IllegalArgumentException("Start date must not exceed end date");
            }
            throw error;
        }
        if (bounds.first() == null || bounds.last() == null) {
            throw new IllegalArgumentException("Start and end dates are required for upstream access");
        }
        boolean dry = enabled(args, "dry_run");
        if (!dry && enabled(args, "real") && !enabled(args, "authorized")) {
            throw new IllegalArgumentException("Real upstream access needs explicit authorize_real for this scoped request");
        }
        return Map.of("dry_run", dry, "version", version, "expected", datesIn(args.get("calendar"), bounds.first(), bounds.last()),
                "request", Map.of("dataset", args.get("dataset"), "frequency", args.get("frequency"),
                        "start_date", bounds.first(), "end_date", bounds.last(), "symbols", args.get("symbols")));
    }

    private static String rowsSource(Map<String, Object> args) {
        if ("1m".equals(args.get("frequency")) && args.get("external_count") instanceof Number count) {
            if (count.longValue() != ((Number) args.get("rows")).longValue()) {
                throw new IllegalArgumentException("Source trading-date metadata must match every minute record");
            }
            return "external";
        }
        if (!enabled(args, "has_trading_date")) {
            throw new IllegalArgumentException("Adapter did not provide reliable external trading dates");
        }
        return "column";
    }

    @SuppressWarnings("unchecked")
    private static List<String> verify(Map<String, Object> args) {
        List<String> expected = (List<String>) args.get("expected");
        String first = (String) args.get("start_date");
        String last = (String) args.get("end_date");
        if (enabled(args, "empty")) return expected.isEmpty() ? List.of(first, last) : expected;
        List<String> actual = (List<String>) args.get("actual_dates");
        if (actual.stream().anyMatch(date -> date.compareTo(first) < 0 || date.compareTo(last) > 0)) {
            throw new IllegalArgumentException("Adapter returned trading dates outside the authorized request");
        }
        List<String> requested = (List<String>) args.get("symbols");
        if (!requested.isEmpty() && !new HashSet<>(requested).containsAll((List<?>) args.get("actual_symbols"))) {
            throw new IllegalArgumentException("Adapter returned symbols outside the authorized request");
        }
        TreeSet<String> unavailable = new TreeSet<>(expected);
        unavailable.removeAll(actual);
        return List.copyOf(unavailable);
    }

    private static Map<String, Object> synthetic(Map<String, Object> args) {
        if (!enabled(args, "synthetic") || !((String) args.get("source")).toLowerCase(Locale.ROOT).contains("synthetic")) {
            throw new IllegalArgumentException("Synthetic adapter requires a synthetic dataset descriptor and provenance");
        }
        List<?> requested = (List<?>) args.get("requested");
        List<?> symbols = requested.isEmpty() ? (List<?>) args.get("symbols") : requested;
        if (symbols.isEmpty()) throw new IllegalArgumentException("Synthetic market input requires explicit example instruments");
        return Map.of("days", datesIn(args.get("days"), (String) args.get("start_date"), (String) args.get("end_date")),
                "symbols", symbols);
    }
}
