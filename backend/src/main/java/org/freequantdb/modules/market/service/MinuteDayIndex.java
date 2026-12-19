package org.freequantdb.modules.market.service;

import org.freequantdb.common.SdkOperation;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Validate the complete source-day to physical row-group partition. */
@Service
public class MinuteDayIndex {
    private final ObjectMapper mapper;
    public MinuteDayIndex(ObjectMapper mapper) { this.mapper = mapper; }

    @SdkOperation("minute_index.decode")
    public Object decode(Map<String, Object> args) {
        return minuteDayIndex(Step.DECODE, args);
    }

    @SdkOperation("minute_index.encode")
    public Object encode(Map<String, Object> args) {
        return minuteDayIndex(Step.ENCODE, args);
    }

    private enum Step {
        DECODE, ENCODE
    }

    private Object minuteDayIndex(Step operation, Map<String, Object> args) {
        try {
            if (operation == Step.ENCODE) {
                if (!(args.get("groups") instanceof Map<?, ?> groups)) throw invalid();
                var sorted = new TreeMap<String, Object>();
                for (var entry : groups.entrySet()) sorted.put((String) entry.getKey(), entry.getValue());
                var pairs = new ArrayList<List<Object>>();
                for (var entry : sorted.entrySet()) pairs.add(List.of(entry.getKey(), entry.getValue()));
                return mapper.writeValueAsString(pairs);
            }
            if (!(args.get("raw") instanceof String raw) || !(args.get("count") instanceof Number value)
                    || !(args.get("first") instanceof String first) || !(args.get("last") instanceof String last))
                throw invalid();
            Object parsed = mapper.readValue(raw, Object.class);
            if (!(parsed instanceof List<?> pairs) || pairs.isEmpty()) throw invalid();
            int count = value.intValue();
            if (count < 0) throw invalid();
            var visited = new boolean[count];
            var result = new LinkedHashMap<String, Object>();
            for (Object item : pairs) {
                if (!(item instanceof List<?> pair) || pair.size() != 2) throw invalid();
                Object candidate = pair.get(0), indexes = pair.get(1);
                if (!(candidate instanceof String date) || !validDate(date) || date.compareTo(first) < 0
                        || date.compareTo(last) > 0 || result.containsKey(date)
                        || !(indexes instanceof List<?> groups) || groups.isEmpty())
                    throw new IllegalArgumentException("Invalid source date in minute trading-day row-group index");
                int previous = -1;
                for (Object group : groups) {
                    if (!(group instanceof Integer || group instanceof Long)) throw invalidGroup();
                    long number = ((Number) group).longValue();
                    if (number <= previous || number >= count || visited[(int) number]) throw invalidGroup();
                    visited[(int) number] = true;
                    previous = (int) number;
                }
                result.put(date, groups);
            }
            for (boolean seen : visited) if (!seen)
                throw new IllegalArgumentException("Minute trading-day index omits physical Parquet row groups");
            return result;
        } catch (JsonProcessingException error) {
            throw invalid();
        }
    }
    private static boolean validDate(String value) {
        try { return LocalDate.parse(value).toString().equals(value); }
        catch (DateTimeParseException error) { return false; }
    }
    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid minute trading-day row-group index");
    }
    private static IllegalArgumentException invalidGroup() {
        return new IllegalArgumentException("Duplicate, unordered or out-of-range minute Parquet row group");
    }
}
