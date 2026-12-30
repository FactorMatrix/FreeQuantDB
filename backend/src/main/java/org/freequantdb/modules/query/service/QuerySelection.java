package org.freequantdb.modules.query.service;

import org.freequantdb.common.SdkOperation;

import org.springframework.stereotype.Service;

import java.math.BigInteger;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.regex.Pattern;

/**
 * Pure read contract. Native clients send field names, schema metadata and normalized date
 * literals.
 */
@Service
public class QuerySelection {

    public static void checkBounds(String start, String end) {
        if (start != null && end != null && start.compareTo(end) > 0)
            throw new IllegalArgumentException("start must not exceed end");
    }

    @SuppressWarnings("unchecked")
    public Object querySelect(Map<String, Object> args) {
        return selection(args);
    }

    @SuppressWarnings("unchecked")
    public Object queryInstruments(Map<String, Object> args) {
        return instruments(args.get("instruments"), false);
    }

    @SuppressWarnings("unchecked")
    public Object queryPage(Map<String, Object> args) {
        return Map.of(
                                    "limit",
                                            new BigInteger(args.get("limit").toString())
                                                    .max(BigInteger.ONE)
                                                    .min(BigInteger.valueOf(1000)),
                                    "offset",
                                            new BigInteger(args.get("offset").toString())
                                                    .max(BigInteger.ZERO));
    }

    @SdkOperation("query.invalidSymbols")
    @SuppressWarnings("unchecked")
    public Object queryInvalidsymbols(Map<String, Object> args) {
        return invalidSymbols((List<String>) args.get("symbols"), patterns(args));
    }

    private static List<String> strings(Object value, boolean scalar, String error) {
        if (scalar && value instanceof String text) return List.of(text);
        if (!(value instanceof List<?> list)
                || list.stream().anyMatch(item -> !(item instanceof String)))
            throw new IllegalArgumentException(error);
        return list.stream().map(String.class::cast).toList();
    }

    private static List<String> instruments(Object value, boolean allowEmpty) {
        if (value == null) return List.of();
        String error = "instruments must be a code or a nonempty list of codes";
        List<String> ids = strings(value, true, error);
        if ((!allowEmpty && ids.isEmpty()) || ids.stream().anyMatch(String::isEmpty))
            throw new IllegalArgumentException(error);
        return ids.stream().distinct().toList();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Pattern> patterns(Map<String, Object> args) {
        var result = new HashMap<String, Pattern>();
        var patterns = (Map<String, String>) args.get("patterns");
        if (patterns != null)
            patterns.forEach((venue, regex) -> result.put(venue, Pattern.compile(regex)));
        return result;
    }

    private static List<String> invalidSymbols(List<String> ids, Map<String, Pattern> rules) {
        var invalid = new ArrayList<String>();
        for (String id : ids) {
            int dot = id.lastIndexOf('.');
            var pattern = dot < 0 ? null : rules.get(id.substring(dot + 1));
            if (pattern == null || !pattern.matcher(id.substring(0, dot)).matches())
                invalid.add(id);
        }
        return invalid;
    }

    @SuppressWarnings("unchecked")
    private static Object selection(Map<String, Object> args) {
        boolean descriptor = Boolean.TRUE.equals(args.get("descriptor"));
        if (!"none".equals(args.get("adjust")))
            throw new IllegalArgumentException(
                    descriptor
                            ? "Catalog queries read the published values without adjustment"
                            : "Only unadjusted market data is available (adjust_type='none')");
        var ids = instruments(args.get("instruments"), descriptor);
        if (args.get("patterns") != null) {
            var invalid = invalidSymbols(ids, patterns(args));
            if (!invalid.isEmpty())
                throw new IllegalArgumentException(
                        "Invalid "
                                + args.get("asset")
                                + " instrument code or suffix: '"
                                + invalid.get(0)
                                + "'");
        }
        var allowed = (List<String>) args.get("allowed");
        Object fields = args.get("fields");
        boolean exactProjection = Boolean.TRUE.equals(args.get("exact_projection"));
        List<String> selected;
        String error = "Unavailable or duplicate fields; allowed=" + allowed;
        if (fields == null) {
            selected = allowed;
        } else if (exactProjection) {
            selected = strings(fields, false, error);
            if (selected.isEmpty() || !allowed.containsAll(selected)
                    || new HashSet<>(selected).size() != selected.size()) {
                throw new IllegalArgumentException(error);
            }
        } else {
            var requested = strings(fields, true, "fields must be a field name or a list of field names");
            if (requested.stream().anyMatch(String::isEmpty) || !allowed.containsAll(requested)) {
                throw new IllegalArgumentException(error);
            }
            var projected = new LinkedHashSet<String>();
            if (args.get("keys") instanceof List<?> keys) {
                for (Object k : keys) {
                    if (k instanceof String key && !key.isEmpty()) projected.add(key);
                }
            }
            projected.addAll(requested);
            selected = List.copyOf(projected);
            if (selected.isEmpty() || !allowed.containsAll(selected)) {
                throw new IllegalArgumentException(error);
            }
        }
        String first = (String) args.get("startTime"), last = (String) args.get("endTime");
        if (!descriptor && "1d".equals(args.get("frequency")) && (first != null || last != null))
            throw new IllegalArgumentException("Time filters apply only to minute data");
        try {
            var start = first == null ? null : OffsetDateTime.parse(first);
            var end = last == null ? null : OffsetDateTime.parse(last);
            if (start != null && end != null && start.isAfter(end))
                throw new IllegalArgumentException("Start time must not exceed end time");
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("Time filters must carry an explicit timezone");
        }
        return Map.of("instruments", ids, "fields", selected);
    }
}
