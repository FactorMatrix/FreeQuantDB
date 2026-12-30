package org.freequantdb.modules.storage.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.catalog.model.ArchiveRowIndex;
import org.freequantdb.modules.catalog.model.CatalogEvidence;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.catalog.service.CatalogPresentation;
import org.freequantdb.modules.validation.service.ParquetEvidenceService;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Storage-owned local Parquet inspection and persistent {@code .state/catalog/inspections} cache,
 * shared by {@link LocalCatalogScan} and workbench calendar views.
 */
@Service
public class PackageEvidenceInspector {
    public static final String INSPECTIONS = ".state/catalog/inspections";
    private static final int MAX_INSPECTION_BYTES = 65_536;
    private static final List<String> STATS = List.of("size_bytes", "rows", "instruments",
            "data_days", "trading_days", "start_date", "end_date");
    private static final List<String> MEASURED_RANGE = List.of("instruments", "data_days", "trading_days", "start_date", "end_date");

    private final ObjectMapper json;
    private final ParquetEvidenceService parquet;

    public PackageEvidenceInspector(ObjectMapper json, ParquetEvidenceService parquet) {
        this.json = json;
        this.parquet = parquet;
    }

    public record Contract(List<String> fields, String instrument, String time, Object kind) {}

    @SuppressWarnings("unchecked")
    public static Contract contract(Map<String, Object> index) {
        return new Contract(List.copyOf((List<String>) index.get("fields")),
                (String) index.get("instrument_column"), (String) index.get("time_column"), index.get("kind"));
    }

    public static boolean missingDirectory(Path root, String relative) {
        try {
            var directory = LocalFileEvidence.checked(root, relative);
            return !Files.readAttributes(directory, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS).isDirectory();
        } catch (NoSuchFileException | NotDirectoryException missing) {
            return true;
        } catch (IOException | IllegalArgumentException uncertain) {
            return false;
        }
    }

    public Map<String, Object> inspectPackage(Path root, Map<String, Object> index, Map<String, Object> row,
                                              boolean deep, boolean minute, boolean readonly, boolean fileStat, boolean absent) {
        String relative = (String) row.get("file");
        var expected = new LinkedHashMap<String, Object>();
        STATS.forEach(k -> { if (row.containsKey(k)) expected.put(k, row.get(k)); });
        expected.put("fields", index.get("fields"));
        var facts = new LinkedHashMap<String, Object>();
        facts.put("expected", expected);
        facts.put("descriptor", row.get("path"));
        facts.put("path", relative);
        facts.put("magnet_error", row.get("magnet_error"));
        var observed = new LinkedHashMap<String, Object>();
        facts.put("observed", observed);
        facts.put("read", "missing");
        var result = new LinkedHashMap<>(row);
        for (int attempt = 0; !absent && attempt < (readonly ? 2 : 1); attempt++) {
            try {
                Path file = LocalFileEvidence.readable(root, relative);
                var stamp = LocalFileEvidence.stamp(file);
                if (stamp == null) { observed.clear(); break; }
                observed.put("size_bytes", jsonInteger(stamp.get(2).longValue()));
                var contract = contract(index);
                Path cache = LocalFileEvidence.checked(root, INSPECTIONS);
                var previous = deep ? null : savedInspection(cache, relative, contract, stamp);
                if (previous != null && previous.containsKey("coverage_error")
                        && CatalogPresentation.object(previous, "observed").keySet().containsAll(Set.of("size_bytes", "fields", "rows"))) {
                    observed.putAll(CatalogPresentation.object(previous, "observed"));
                    facts.put("error", previous.get("coverage_error"));
                } else {
                    var bounds = CatalogManifest.bounds(row.get("period"));
                    var value = ArchiveRowIndex.hasExplicitRowOrder(row)
                            ? parquet.inspect(file, contract.fields(), contract.instrument(), contract.time(), deep,
                                    deep && minute, bounds.start().toString(), bounds.end().toString(), row)
                            : parquet.inspect(file, contract.fields(), contract.instrument(), contract.time(), deep,
                                    deep && minute, bounds.start().toString(), bounds.end().toString());
                    if (!stamp.equals(LocalFileEvidence.stamp(file))) {
                        if (readonly && attempt == 0) continue;
                        throw new IOException("Parquet changed while it was being checked");
                    }
                    observed.putAll(CatalogPresentation.object(value, "observed"));
                    if (observed.get("rows") instanceof Number count) observed.put("rows", jsonInteger(count.longValue()));
                    for (String key : MEASURED_RANGE)
                        if (observed.get(key) instanceof Number count) observed.put(key, jsonInteger(count.longValue()));
                    facts.put("error", value.get("coverage_error"));
                    if (!readonly) {
                        var evidence = new LinkedHashMap<>(value);
                        evidence.put("observed", observed);
                        evidence.put("fingerprint", fingerprint(contract, stamp));
                        try {
                            FileOperations.writeAtomic(cache.resolve(cacheName(relative)), json.writeValueAsBytes(evidence), false);
                        } catch (IOException ignored) { /* A read-only cache does not invalidate the inspection. */ }
                    }
                }
                facts.put("read", "observed");
                if (fileStat) result.put("_file_stat", List.of(stamp.get(2), stamp.get(3)));
                break;
            } catch (NoSuchFileException | NotDirectoryException missing) {
                observed.clear();
                break;
            } catch (IOException | RuntimeException invalid) {
                facts.put("read", "invalid");
                facts.put("error", Objects.toString(invalid.getMessage(), "Invalid Parquet file"));
                break;
            }
        }
        result.put("expected", expected);
        result.put("observed", observed);
        result.putAll(CatalogEvidence.verify(facts));
        return result;
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> savedInspection(Path inspections, String relative, Contract contract, List<Number> stamp) {
        try (var input = Files.newInputStream(inspections.resolve(cacheName(relative)), LinkOption.NOFOLLOW_LINKS)) {
            byte[] bytes = input.readNBytes(MAX_INSPECTION_BYTES + 1);
            if (bytes.length > MAX_INSPECTION_BYTES) return null;
            Map<String, Object> saved = json.readValue(bytes, new TypeReference<>() {});
            return sameFingerprint(saved.get("fingerprint"), fingerprint(contract, stamp)) ? saved : null;
        } catch (IOException | RuntimeException ignored) {
            return null;
        }
    }

    public static String cacheName(String relative) {
        return HexFormat.of().formatHex(digest().digest(relative.getBytes(StandardCharsets.UTF_8))) + ".json";
    }

    public static List<Object> fingerprint(Contract contract, List<Number> stamp) {
        var fields = new ArrayList<Object>(stamp);
        fields.add(contract.instrument());
        fields.add(contract.time());
        fields.add(contract.kind());
        return fields;
    }

    public static boolean sameFingerprint(Object saved, List<Object> expected) {
        if (!(saved instanceof List<?> actual) || actual.size() != expected.size()) return false;
        boolean crossDevice = actual.size() == 8
                && actual.get(0) instanceof Number aDev && expected.get(0) instanceof Number bDev
                && aDev.longValue() != bDev.longValue()
                && actual.get(2) instanceof Number && expected.get(2) instanceof Number
                && actual.get(3) instanceof Number && expected.get(3) instanceof Number;
        for (int i = 0; i < expected.size(); i++) {
            if (crossDevice && (i == 0 || i == 1 || i == 4)) continue;
            Object left = actual.get(i), right = expected.get(i);
            if (crossDevice && i == 3) {
                if (!LocalFileEvidence.sameMtimeValues(left, right)) return false;
                continue;
            }
            if (left instanceof Number a && right instanceof Number b) {
                if (a.longValue() != b.longValue()) return false;
            } else if (!Objects.equals(left, right)) return false;
        }
        return true;
    }

    public static Number jsonInteger(long value) {
        if (value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE) return Integer.valueOf((int) value);
        return Long.valueOf(value);
    }

    private static MessageDigest digest() {
        try { return MessageDigest.getInstance("SHA-256"); }
        catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
    }
}
