package org.freequantdb.modules.catalog.service;

import org.freequantdb.interfaces.sdk.ManagementDomain;

import java.math.BigInteger;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.YearMonth;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.Set;

import org.springframework.stereotype.Service;

/** Intersect explicit day limits with an optional calendar year or month. */
@Service
public class ScopeBounds implements ManagementDomain {
    public record Bounds(String first, String last) {}

    @Override
    public Set<String> operations() {
        return Set.of("dataset.bounds");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        return resolve(args);
    }

    public static Bounds resolve(Map<String, Object> args) {
        Object year = args.get("year");
        Object month = args.get("month");
        if (month != null && year == null) {
            throw new IllegalArgumentException("A download month requires a year");
        }
        LocalDate first = parseDate(args.get("start_date"));
        LocalDate last = parseDate(args.get("end_date"));
        if (year != null) {
            try {
                int number = integer(year);
                if (number < 1 || number > 9999) {
                    throw new DateTimeException("Year outside supported range");
                }
                LocalDate lower = LocalDate.of(number, month == null ? 1 : integer(month), 1);
                LocalDate upper = YearMonth.of(number, month == null ? 12 : integer(month)).atEndOfMonth();
                if (first == null || lower.isAfter(first)) first = lower;
                if (last == null || upper.isBefore(last)) last = upper;
            } catch (DateTimeException | NumberFormatException error) {
                throw new IllegalArgumentException("Invalid calendar year or month");
            }
        }
        if (first != null && last != null && first.isAfter(last)) {
            throw new IllegalArgumentException("start_date must not exceed end_date");
        }
        return new Bounds(first == null ? null : first.toString(), last == null ? null : last.toString());
    }

    private static int integer(Object value) {
        if (value instanceof Boolean truth) return truth ? 1 : 0;
        if (value instanceof Integer || value instanceof Long || value instanceof BigInteger) {
            return Integer.parseInt(value.toString());
        }
        throw new NumberFormatException("Expected integer");
    }

    private static LocalDate parseDate(Object value) {
        if (value == null || "".equals(value) || Boolean.FALSE.equals(value)
                || (value instanceof Number amount && amount.doubleValue() == 0)) {
            return null;
        }
        String text = value.toString();
        try {
            LocalDate date;
            if (text.length() == 8 && !text.contains("W")) {
                date = LocalDate.parse(text, DateTimeFormatter.BASIC_ISO_DATE);
            } else if (text.contains("W")) {
                String separated = text.replaceFirst("^([0-9]{4})W([0-9]{2})([1-7])?$", "$1-W$2-$3");
                if (separated.length() == 8) separated += "-1";
                else if (separated.endsWith("-")) separated += "1";
                date = LocalDate.parse(separated, DateTimeFormatter.ISO_WEEK_DATE);
            } else {
                date = LocalDate.parse(text);
            }
            if (date.getYear() >= 1 && date.getYear() <= 9999) {
                return date;
            }
        } catch (DateTimeException ignored) {
            // Keep a consistent error for unsupported input dates.
        }
        throw new IllegalArgumentException("Invalid isoformat string: '" + text + "'");
    }
}
