package org.freequantdb.modules.workbench.service;

import org.freequantdb.modules.catalog.model.ArchiveRowIndex;
import org.freequantdb.modules.catalog.model.CatalogEvidence;
import org.freequantdb.modules.catalog.model.CatalogManifest;

import org.freequantdb.infrastructure.filesystem.FileOperations;
import org.freequantdb.infrastructure.torrent.TorrentSessions;
import org.freequantdb.modules.catalog.service.CatalogPresentation;
import org.freequantdb.modules.download.repository.TaskStorage;
import org.freequantdb.modules.download.service.DownloadManagement;
import org.freequantdb.modules.query.service.ParquetEvidenceService;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.repository.InventoryQueryStorage;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Read local calendar facts off the request path without touching downloads or catalog files. */
@Service
public final class CalendarEvidence {
    private static final String DATABASE = ".state/state/index.sqlite3";
    private static final String INSPECTIONS = ".state/catalog/inspections";
    private static final int MIN_PREFIX_BATCH = 128;
    private static final int MAX_FOOTERS = 24_576;
    private static final int MAX_INSPECTION_BYTES = 65_536;
    private static final List<String> STATS = List.of("size_bytes", "rows", "instruments",
            "data_days", "trading_days", "start_date", "end_date");
    private static final List<String> MEASURED_RANGE = List.of("instruments", "data_days", "trading_days", "start_date", "end_date");

    private final ObjectMapper json;
    private final InventoryQueryStorage inventory;
    private final TaskStorage tasks;
    private final TorrentSessions torrents;
    private final ParquetEvidenceService parquet;
    private final Map<FooterKey, Footer> footers = new LinkedHashMap<>(256, 0.75f, true) {
        @Override protected boolean removeEldestEntry(Map.Entry<FooterKey, Footer> eldest) {
            return size() > MAX_FOOTERS;
        }
    };

    public CalendarEvidence(ObjectMapper json, InventoryQueryStorage inventory, TaskStorage tasks,
                            TorrentSessions torrents, ParquetEvidenceService parquet) {
        this.json = json;
        this.inventory = inventory;
        this.tasks = tasks;
        this.torrents = torrents;
        this.parquet = parquet;
    }

    private record Contract(List<String> fields, String instrument, String time, Object kind) {}
    private record Package(Map<String, Object> descriptor, String file, String year, String identity) {}
    private record Inspections(Path path) {}
    private record FooterKey(Path path, Contract contract, Inspections inspections) {}
    private record Footer(List<Number> stamp, Map<String, Object> observed, String error) {}
    private record Observation(String read, Map<String, Object> observed, String error, List<Number> stamp) {
        static Observation missing() { return new Observation("missing", Map.of(), null, List.of()); }
        static Observation invalid(String error) { return new Observation("invalid", Map.of(), error, List.of()); }
    }

    /** Inspect the package for a catalog scan. A writable scan also stores verified evidence for later calendar reads. */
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
                            synchronized (footers) { footers.remove(new FooterKey(file, contract, new Inspections(cache))); }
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

    private static String cacheName(String relative) {
        return HexFormat.of().formatHex(digest().digest(relative.getBytes(StandardCharsets.UTF_8))) + ".json";
    }

    private static List<Object> fingerprint(Contract contract, List<Number> stamp) {
        var fields = new ArrayList<Object>(stamp);
        fields.add(contract.instrument());
        fields.add(contract.time());
        fields.add(contract.kind());
        return fields;
    }

    public Set<String> receiving(Path root) {
        return torrents.downloads(root.toAbsolutePath().normalize(), true);
    }

    public List<Map<String, Object>> observe(Path root, Map<String, Object> index,
                                             List<Map<String, Object>> descriptors) {
        if (descriptors.isEmpty()) return List.of();
        try {
            return observeRoot(root.toRealPath(), index, descriptors);
        } catch (IOException error) {
            throw new UncheckedIOException("无法检查本地数据。", error);
        }
    }

    private List<Map<String, Object>> observeRoot(Path root, Map<String, Object> index,
                                                    List<Map<String, Object>> descriptors) throws IOException {
        String scope = index.get("scope") instanceof String s && !s.isEmpty()
                ? CatalogManifest.validateScope(s)
                : CatalogManifest.validateScope(index.get("dataset") + "/" + index.get("frequency"));
        String dataset = index.get("dataset") instanceof String d && !d.isEmpty()
                ? d : CatalogManifest.storageDataset(scope, index);
        String frequency = index.get("frequency") instanceof String f
                ? f : CatalogManifest.storageFrequency(scope, index);
        var contract = contract(index);
        var packages = new ArrayList<Package>(descriptors.size());
        var identities = new LinkedHashSet<String>();
        String prefix = "data/" + scope + "/";
        for (var descriptor : descriptors) {
            var period = (String) descriptor.get("period");
            String file = descriptor.get("file") instanceof String declared ? declared
                    : "data/" + CatalogManifest.filePath(scope, period);
            if (!file.startsWith(prefix)) throw new IllegalArgumentException("本地数据包路径与目录不一致。");
            var identity = (String) descriptor.get("info_hash");
            if (identity != null) identities.add(identity);
            packages.add(new Package(descriptor, file, period.substring(0, 4), identity));
        }

        var database = LocalFileEvidence.checked(root, DATABASE);
        var snapshot = Files.notExists(database, LinkOption.NOFOLLOW_LINKS)
                ? InventoryQueryStorage.CalendarSnapshot.empty()
                : inventory.calendarByScope(database, scope, dataset, frequency, List.copyOf(identities));
        Set<String> attached = torrents.downloads(root, false);
        Set<String> receiving = receiving(root);
        Set<String> authorized = tasks.authorized(database);
        var absentYears = absentYears(root, scope, packages);
        var inspections = inspectionDirectory(root);
        var rows = new ArrayList<Map<String, Object>>(packages.size());
        for (var item : packages) {
            var file = absentYears.contains(item.year()) ? Observation.missing()
                    : inspect(root, inspections, item, contract);
            rows.add(project(item, file, contract,
                    snapshot.files().get(item.file()),
                    projectedTask(item, snapshot.tasks(), attached, receiving, authorized)));
        }
        return List.copyOf(rows);
    }

    @SuppressWarnings("unchecked")
    private static Contract contract(Map<String, Object> index) {
        return new Contract(List.copyOf((List<String>) index.get("fields")),
                (String) index.get("instrument_column"), (String) index.get("time_column"), index.get("kind"));
    }

    private static Set<String> absentYears(Path root, String scope, List<Package> packages) {
        if (packages.size() < MIN_PREFIX_BATCH) return Set.of();
        String prefix = "data/" + scope;
        var years = new LinkedHashSet<String>();
        packages.forEach(item -> years.add(item.year()));
        if (missingDirectory(root, prefix)) return years;
        years.removeIf(year -> !missingDirectory(root, prefix + "/" + year));
        return years;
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

    private static Inspections inspectionDirectory(Path root) {
        try {
            var candidate = LocalFileEvidence.checked(root, INSPECTIONS);
            var stats = Files.readAttributes(candidate, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            return stats.isDirectory() ? new Inspections(candidate) : null;
        } catch (IOException | IllegalArgumentException unavailable) {
            return null;
        }
    }

    private Observation inspect(Path root, Inspections inspections, Package item, Contract contract) {
        try {
            for (int attempt = 0; attempt < 2; attempt++) {
                var path = LocalFileEvidence.readable(root, item.file());
                var stamp = LocalFileEvidence.stamp(path);
                if (stamp == null) return Observation.missing();
                var key = new FooterKey(path, contract, inspections);
                Footer observed;
                synchronized (footers) { observed = footers.get(key); }
                if (observed != null && observed.stamp().equals(stamp))
                    return new Observation("observed", observed.observed(), observed.error(), stamp);
                observed = footer(path, inspections, item, contract, stamp);
                if (!stamp.equals(LocalFileEvidence.stamp(path))) continue;
                synchronized (footers) { footers.put(key, observed); }
                return new Observation("observed", observed.observed(), observed.error(), stamp);
            }
            return Observation.invalid("Parquet changed while it was being checked");
        } catch (NoSuchFileException | NotDirectoryException missing) {
            return Observation.missing();
        } catch (IOException | RuntimeException error) {
            return Observation.invalid(Objects.toString(error.getMessage(), "无法读取 Parquet。"));
        }
    }

    private Footer footer(Path path, Inspections inspections, Package item, Contract contract, List<Number> stamp)
            throws IOException {
        var result = parquet.inspectLight(path, contract.fields(), contract.instrument(), contract.time());
        var observed = new LinkedHashMap<>(CatalogPresentation.object(result, "observed"));
        observed.put("size_bytes", jsonInteger(stamp.get(2).longValue()));
        if (observed.get("rows") instanceof Number count) observed.put("rows", jsonInteger(count.longValue()));
        String error = (String) result.get("coverage_error");
        if (error == null && inspections != null) {
            var previous = savedInspection(inspections.path(), item.file(), contract, stamp);
            if (previous != null) {
                var prior = CatalogPresentation.object(previous, "observed");
                for (String key : MEASURED_RANGE) if (prior.get(key) != null) observed.put(key, prior.get(key));
                if (previous.get("coverage_error") instanceof String priorError) error = priorError;
            }
        }
        return new Footer(stamp, Map.copyOf(observed), error);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> savedInspection(Path inspections, String relative, Contract contract, List<Number> stamp) {
        try (var input = Files.newInputStream(inspections.resolve(cacheName(relative)), LinkOption.NOFOLLOW_LINKS)) {
            byte[] bytes = input.readNBytes(MAX_INSPECTION_BYTES + 1);
            if (bytes.length > MAX_INSPECTION_BYTES) return null;
            var previous = json.readValue(bytes, Map.class);
            var expected = fingerprint(contract, stamp);
            if (previous == null || !(previous.get("fingerprint") instanceof List<?> saved)
                    || saved.size() != expected.size()) return null;
            for (int i = 0; i < expected.size(); i++) {
                Object before = expected.get(i), after = saved.get(i);
                if (before instanceof Number) {
                    if (!(after instanceof Number) || !before.toString().equals(after.toString())) return null;
                } else if (!Objects.equals(before, after)) return null;
            }
            return previous;
        } catch (IOException | IllegalArgumentException unavailable) {
            return null;
        }
    }

    private static MessageDigest digest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException(unavailable);
        }
    }

    private static Number jsonInteger(long value) {
        if (value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE) return (int) value;
        return value;
    }

    private static Map<String, Object> projectedTask(Package item,
                                                    Map<String, InventoryQueryStorage.LocalTask> stored,
                                                    Set<String> attached, Set<String> receiving, Set<String> authorized) {
        if (item.identity() == null) return Map.of();
        var task = stored.get(item.identity());
        if (task == null || task.status() == null) return Map.of();
        String status = task.status(), reason = task.reason();
        boolean authorizedNow = authorized.contains(item.identity()) || attached.contains(item.identity());
        if ("downloading".equals(status) && !receiving.contains(item.identity())
                || !authorizedNow && (DownloadManagement.activeStates().contains(status)
                    || "queued".equals(status) || "retry_wait".equals(status))) {
            status = "paused";
            reason = "manual_resume_required";
        }
        return reason == null ? Map.of("status", status) : Map.of("status", status, "reason", reason);
    }

    private static Map<String, Object> project(Package item, Observation file, Contract contract,
                                                InventoryQueryStorage.LocalPackage active, Map<String, Object> task) {
        var descriptor = item.descriptor();
        if ("missing".equals(file.read()) && task.isEmpty() && active == null
                && "missing".equals(descriptor.get("local_status")) && descriptor.get("status") != null)
            return descriptor;
        var row = new LinkedHashMap<>(descriptor);
        var expected = new LinkedHashMap<String, Object>();
        for (String key : STATS) if (descriptor.containsKey(key)) expected.put(key, descriptor.get(key));
        expected.put("fields", contract.fields());
        var evidence = new LinkedHashMap<String, Object>();
        evidence.put("path", item.file());
        evidence.put("descriptor", descriptor.get("path"));
        evidence.put("read", file.read());
        evidence.put("expected", expected);
        evidence.put("observed", file.observed());
        evidence.put("error", file.error());
        evidence.put("magnet_error", descriptor.get("magnet_error"));
        row.putAll(CatalogEvidence.verify(evidence));

        var version = new LinkedHashMap<String, Object>();
        version.put("file", item.file());
        version.put("local_hash", active == null ? null : active.identity());
        version.put("info_hash", item.identity());
        version.put("local_status", row.get("local_status"));
        version.put("same_file", active != null && "observed".equals(file.read())
                && CatalogPresentation.number(file.observed(), "rows") > 0
                && file.stamp().get(2).longValue() == active.size() && file.stamp().get(3).longValue() == active.modified());
        var decision = CatalogEvidence.version(version);
        if (decision.remove("issue") instanceof Map<?, ?> problem) {
            var issues = new ArrayList<Object>((List<?>) row.get("issues"));
            issues.add(problem);
            row.put("issues", List.copyOf(issues));
        }
        row.putAll(decision);

        var observed = new LinkedHashMap<>(file.observed());
        if ("available".equals(row.get("local_status"))) {
            observed.putIfAbsent("start_date", descriptor.get("start_date"));
            observed.putIfAbsent("end_date", descriptor.get("end_date"));
        } else if ("new_version".equals(row.get("local_status")) && active != null
                && active.first() != null && active.last() != null) {
            row.put("previous_range", List.of(active.first(), active.last()));
        }
        row.put("observed", observed);
        row.put("task", task.isEmpty() ? null : task);
        row.putAll(CatalogPresentation.project(row));
        row.remove("previous_range");
        return row;
    }
}
