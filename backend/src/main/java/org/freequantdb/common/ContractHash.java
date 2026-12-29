package org.freequantdb.common;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

/** Deterministic wire-compatible SHA-256 hashing for dataset contract bodies. */
public final class ContractHash {
    private static final List<String> VOLATILE_KEYS = List.of(
            "calendars", "calendar", "instruments", "sessions", "legacy_schema_hashes");

    private ContractHash() {}

    public static String hash(ObjectMapper json, Map<String, Object> body) {
        var signed = new LinkedHashMap<>(body);
        for (String key : VOLATILE_KEYS) signed.remove(key);
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(
                    literal(json, signed).getBytes(StandardCharsets.US_ASCII)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    /** Exact wire format matching Python's json.dumps(..., sort_keys=True) with ASCII escapes. */
    private static String literal(ObjectMapper json, Object value) {
        if (value instanceof Map<?, ?> map) {
            var text = new StringJoiner(", ", "{", "}");
            var keys = map.keySet().stream().map(String.class::cast)
                    .sorted(ContractHash::compareCodePoints).toList();
            for (String key : keys) text.add(literal(json, key) + ": " + literal(json, map.get(key)));
            return text.toString();
        }
        if (value instanceof Collection<?> list) {
            var text = new StringJoiner(", ", "[", "]");
            list.forEach(v -> text.add(literal(json, v)));
            return text.toString();
        }
        if (value instanceof Double || value instanceof Float) {
            double floating = ((Number) value).doubleValue();
            if (floating == 0) return Double.doubleToRawLongBits(floating) < 0 ? "-0.0" : "0.0";
            if (!Double.isFinite(floating))
                throw new IllegalArgumentException("Invalid floating point registry value");
            var decimal = new java.math.BigDecimal(
                    com.fasterxml.jackson.core.io.schubfach.DoubleToDecimal.toString(floating))
                    .stripTrailingZeros();
            if (Math.abs(floating) < Double.MIN_NORMAL && decimal.precision() > 1) {
                var oneDigit = new java.math.BigDecimal(floating).round(
                        new java.math.MathContext(1, java.math.RoundingMode.HALF_EVEN));
                if (oneDigit.doubleValue() == floating) decimal = oneDigit.stripTrailingZeros();
            }
            int exponent = decimal.precision() - decimal.scale() - 1;
            if (exponent < -4 || exponent >= 16)
                return decimal.movePointLeft(exponent).toPlainString()
                        + String.format(Locale.ROOT, "e%+03d", exponent);
            return decimal.toPlainString() + (decimal.scale() <= 0 ? ".0" : "");
        }
        try {
            String quoted = json.writeValueAsString(value);
            var out = new StringBuilder();
            for (int i = 0; i < quoted.length(); i++) {
                char c = quoted.charAt(i);
                if (c == '\\' && i + 1 < quoted.length()) {
                    char escape = quoted.charAt(++i);
                    out.append(c).append(escape);
                    if (escape == 'u') {
                        out.append(quoted.substring(i + 1, i + 5).toLowerCase(Locale.ROOT));
                        i += 4;
                    }
                } else if (c >= 0x7f) {
                    out.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
                } else {
                    out.append(c);
                }
            }
            return out.toString();
        } catch (IOException error) {
            throw new IllegalArgumentException("Invalid market registry JSON", error);
        }
    }

    private static int compareCodePoints(String a, String b) {
        int i = 0, j = 0;
        while (i < a.length() && j < b.length()) {
            int x = a.codePointAt(i), y = b.codePointAt(j);
            if (x != y) return Integer.compare(x, y);
            i += Character.charCount(x);
            j += Character.charCount(y);
        }
        return Integer.compare(a.length() - i, b.length() - j);
    }
}
