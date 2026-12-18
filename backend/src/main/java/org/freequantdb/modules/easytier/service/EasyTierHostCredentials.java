package org.freequantdb.modules.easytier.service;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/** Convert the credential protocol to UI summaries without echoing private keys in list or revoke replies. */
final class EasyTierHostCredentials {
    private EasyTierHostCredentials() {}

    static Object execute(String operation, Map<String, Object> args, Function<List<String>, Object> run) {
        return switch (operation) {
            case "list" -> {
                var reply = response(run.apply(List.of("credential", "list")));
                if (!(reply.getOrDefault("credentials", List.of()) instanceof List<?> rows)) throw invalid();
                yield rows.stream().filter(row -> row instanceof Map<?, ?> map && map.get("credential_id") instanceof String)
                        .map(row -> summary((Map<?, ?>) row)).toList();
            }
            case "issue" -> {
                if (!(args.get("ttl") instanceof Integer ttl) || ttl <= 0 || !(args.get("reusable") instanceof Boolean reusable))
                    throw new IllegalArgumentException("入网凭据有效期必须是正整数秒数。");
                var reply = response(run.apply(List.of("credential", "generate", "--ttl", ttl.toString(), "--reusable", reusable.toString())));
                if (!(reply.get("credential_id") instanceof String id) || id.isEmpty()
                        || !(reply.get("credential_secret") instanceof String secret) || secret.isEmpty()) throw invalid();
                var result = summary(reply);
                result.put("credential", secret);
                result.put("reusable", reusable);
                yield result;
            }
            case "revoke" -> {
                if (!(args.get("credential") instanceof String id) || !id.matches("[0-9a-fA-F-]{1,64}"))
                    throw new IllegalArgumentException("入网凭据编号无效。");
                yield Boolean.TRUE.equals(response(run.apply(List.of("credential", "revoke", "--", id))).get("success"));
            }
            default -> throw new IllegalArgumentException("Unknown EasyTier credential operation");
        };
    }

    private static IllegalArgumentException invalid() { return new IllegalArgumentException("EasyTier 凭据响应格式无效。"); }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> response(Object value) {
        if (!(value instanceof Map<?, ?>)) throw invalid();
        return (Map<String, Object>) value;
    }

    static Map<String, Object> summary(Map<?, ?> row) {
        var out = new LinkedHashMap<String, Object>();
        out.put("id", row.get("credential_id"));
        Object expiry = row.get("expiry_unix");
        try {
            if (expiry != null && expiry.toString().matches("[0-9]{1,19}")) {
                long seconds = Long.parseLong(expiry.toString());
                if (seconds > 0) {
                    var utc = Instant.ofEpochSecond(seconds).atOffset(ZoneOffset.UTC);
                    if (utc.getYear() <= 9999) out.put("expires_at", DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ssxxx").format(utc));
                }
            }
        } catch (NumberFormatException | DateTimeException ignored) { }
        if (row.get("reusable") instanceof Boolean flag) out.put("reusable", flag);
        return out;
    }
}
