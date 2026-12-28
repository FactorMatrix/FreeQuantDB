package org.freequantdb.modules.storage.model;

import org.freequantdb.modules.catalog.model.CatalogManifest;

import org.freequantdb.infrastructure.metainfo.MagnetParser;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.service.CatalogPresentation;
import org.freequantdb.modules.market.service.MarketDefinitions;
import org.freequantdb.modules.storage.repository.RegistryStorage;

import static org.freequantdb.modules.catalog.model.CatalogManifest.require;

import org.springframework.stereotype.Service;

import java.util.*;
import java.util.regex.Pattern;

/** Validate local native publication records before accepting their file and torrent identity. */
@Service
public class EntryContract {
    private static final Pattern HEX64 = Pattern.compile("[0-9a-f]{64}");
    private static final Pattern HEX40 = Pattern.compile("[0-9a-f]{40}");
    private static final Pattern CONTENT_ID = Pattern.compile("sha256-[0-9a-f]{64}");

    public static String contentIdentity(String sha256) {
        if (!hex(HEX64, sha256)) throw new IllegalArgumentException("Invalid SHA-256 digest for content identity");
        return "sha256-" + sha256;
    }

    public static boolean isBtInfoHash(Object raw) {
        return hex(HEX40, raw);
    }

    public static boolean isContentIdentity(Object raw) {
        return hex(CONTENT_ID, raw);
    }

    public static boolean isValidStorageIdentity(Object raw) {
        return isBtInfoHash(raw) || isContentIdentity(raw);
    }

    /** Return the canonical storage key: real BT info_hash when present, else explicit local_hash. */
    public static String storageId(Map<String, Object> entry) {
        if (entry == null) return null;
        if (entry.get("info_hash") instanceof String hash && !hash.isBlank()) return hash;
        if (entry.get("local_hash") instanceof String local && !local.isBlank()) return local;
        return null;
    }

    private static boolean integer(Object o) {
        return o instanceof Integer || o instanceof Long || o instanceof java.math.BigInteger;
    }

    private static boolean positive(Object o) {
        return integer(o) && new java.math.BigInteger(o.toString()).signum() > 0;
    }

    private static boolean hex(Pattern regex, Object raw) {
        return raw instanceof String s && regex.matcher(s).matches();
    }

    private static boolean empty(Object o) {
        return o == null
                || "".equals(o)
                || o instanceof List<?> l && l.isEmpty()
                || o instanceof Map<?, ?> m && m.isEmpty()
                || Boolean.FALSE.equals(o);
    }

    public static void validateMagnet(Map<String,Object> entry) {
        require(Integer.valueOf(2).equals(entry.get("schema_version")), "Expected a sparse magnet entry");
        require(!empty(entry.get("magnet")), "Invalid magnet package metadata");
        validate(entry, true);
    }

    public static void validate(Map<String, Object> entry, MarketDefinitions definitions, String database) {
        String scope = CatalogManifest.requireScope(entry);
        String dataset = (String) entry.get("dataset");
        Object frequency = entry.get("frequency");
        validate(entry, Integer.valueOf(2).equals(entry.get("schema_version"))
                || (dataset != null && frequency != null && definitions.supports(dataset, frequency))
                || RegistryStorage.hasRegisteredScope(database, scope));
    }

    private static void validate(Map<String,Object> entry, boolean supported) {
        boolean sparse = Integer.valueOf(2).equals(entry.get("schema_version"));
        var evidence = new HashMap<>(entry);
        if (!sparse) evidence.put("symbols", null);
        evidence.put("supported",supported);
        evidence.put("provenance", !empty(entry.get("source")) && !empty(entry.get("license")));
        Object magnet = entry.get("magnet");
        evidence.put("has_magnet", !empty(magnet));
        validateFields(evidence);
        if (!empty(magnet) && !MagnetParser.parse(magnet).identity().equals(entry.get("info_hash")))
            throw new IllegalArgumentException("Magnet info-hash does not match trusted manifest");
    }

    @SdkOperation("manifest.entry")
    public Object manifestEntry(Map<String, Object> p) {
        return validateFields(p);
    }

    private static boolean validateFields(Map<String, Object> p) {
        var range = CatalogManifest.bounds(p.get("period"));
        require(range.kind().equals(p.get("period_kind")), "Invalid market package period");
        boolean sparse = Integer.valueOf(2).equals(p.get("schema_version"));
        if (!sparse)
            require(
                    Boolean.TRUE.equals(p.get("supported")),
                    "Unsupported market package frequency for "
                            + p.get("dataset")
                            + ": "
                            + p.get("frequency"));
        String pScope = CatalogManifest.requireScope(p);
        String expected = "data/" + CatalogManifest.filePath(pScope, p.get("period"));
        require(
                expected.equals(p.get("file")) && positive(p.get("version")),
                "Invalid immutable file identity or manifest version");
        require(
                p.get("published_version") == null
                        || !sparse && positive(p.get("published_version")),
                "Invalid source catalog revision");
        if (Integer.valueOf(1).equals(p.get("schema_version"))) rich(p, range);
        else if (sparse) sparse(p, range);
        else throw new IllegalArgumentException("Unsupported manifest entry version");
        var asOf = p.get("as_of");
        var asDate = empty(asOf) ? null : CatalogManifest.date(asOf);
        require(
                p.get("complete") instanceof Boolean
                        && (empty(asOf)
                                || asDate != null
                                        && asDate.toString().compareTo((String) p.get("start_date"))
                                                >= 0
                                        && !asDate.isAfter(range.end())),
                "Invalid market package completion metadata");
        boolean hasMagnet = Boolean.TRUE.equals(p.get("has_magnet"));
        if (!sparse || hasMagnet) {
            require(
                    "v1".equals(p.get("torrent_format")) && hex(HEX40, p.get("info_hash")),
                    "Unsupported torrent format/hash");
        } else {
            boolean preservedBt = "v1".equals(p.get("torrent_format")) && hex(HEX40, p.get("info_hash"));
            boolean contentOnly = p.get("info_hash") == null
                    && p.get("torrent_format") == null
                    && hex(HEX64, p.get("sha256"))
                    && contentIdentity((String) p.get("sha256")).equals(p.get("local_hash"));
            require(preservedBt || contentOnly, "Unsupported local package identity");
        }
        return true;
    }

    private static void sparse(Map<String, Object> p, CatalogManifest.Period range) {
        var start = range.start().toString();
        var end = range.end().toString();
        require(
                start.equals(p.get("trading_date"))
                        && start.equals(p.get("start_date"))
                        && end.equals(p.get("end_date")),
                "Magnet package dates must match its nominal period");
        for (String key : List.of("rows", "symbols"))
            require(p.get(key) == null, "Invalid magnet package metadata");
        for (String key :
                List.of(
                        "trading_days",
                        "day_groups",
                        "daily_sources",
                        "schema_hash",
                        "complete",
                        "as_of")) require(empty(p.get(key)), "Invalid magnet package metadata");
        boolean hasMagnet = Boolean.TRUE.equals(p.get("has_magnet"));
        boolean hasSha = hex(HEX64, p.get("sha256"));
        require(
                (hasMagnet && p.get("sha256") == null || !hasMagnet && hasSha)
                        && (p.get("size") == null || positive(p.get("size"))),
                "Invalid magnet package metadata");
    }

    private static void rich(Map<String, Object> p, CatalogManifest.Period range) {
        var days = (List<?>) p.get("trading_days");
        var sorted = new TreeSet<String>();
        for (Object day : days) {
            require(
                    CatalogManifest.date(day) != null,
                    "Invalid market package trading-day coverage");
            sorted.add((String) day);
        }
        require(
                !days.isEmpty()
                        && new ArrayList<>(sorted).equals(days)
                        && sorted.first().equals(p.get("start_date"))
                        && sorted.first().equals(p.get("trading_date"))
                        && sorted.last().equals(p.get("end_date"))
                        && sorted.first().compareTo(range.start().toString()) >= 0
                        && sorted.last().compareTo(range.end().toString()) <= 0,
                "Invalid market package trading-day coverage");
        var groups = CatalogPresentation.object(p, "day_groups");
        var digests = CatalogPresentation.object(p, "daily_sources");
        var reason = "Invalid file-bound trading-day row-group index or source digest";
        require(
                groups.keySet().equals(sorted)
                        && digests.keySet().equals(sorted)
                        && digests.values().stream().allMatch(d -> hex(HEX64, d)),
                reason);
        var ids = new HashSet<Integer>();
        for (Object raw : groups.values()) {
            require(raw instanceof List<?> values && !values.isEmpty(), reason);
            for (Object o : (List<?>) raw)
                require(o instanceof Integer n && n >= 0 && ids.add(n), reason);
        }
        for (int i = 0; i < ids.size(); i++) require(ids.contains(i), reason);
        require(positive(p.get("size")), "Invalid immutable file identity or manifest version");
        require(hex(HEX64, p.get("sha256")), "Invalid SHA-256");
        require(Boolean.TRUE.equals(p.get("provenance")), "Missing provenance");
    }
}
