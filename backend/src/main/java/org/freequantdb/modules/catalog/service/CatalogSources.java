package org.freequantdb.modules.catalog.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.sqlite.RootFileLock;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.CatalogLocation;
import org.freequantdb.modules.settings.service.RootSettings;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;

/** Share source selection, synchronization and status recording across jobs and interactive requests. */
@Service
@SuppressWarnings("unchecked")
public final class CatalogSources {
    private final CatalogMirrorSync mirrors;
    private final RootSettings settings;
    private final AsyncOperations jobs;

    public CatalogSources(CatalogMirrorSync mirrors, RootSettings settings, AsyncOperations jobs) {
        this.mirrors = mirrors;
        this.settings = settings;
        this.jobs = jobs;
    }

    @SdkOperation("catalog.refresh")
    public CompletableFuture<Map<String,Object>> catalogRefresh(Map<String,Object> args) {
        return jobs.remote(() -> Map.of("value", refresh(root(args), args.get("source"), defaultSource(args),
                Boolean.TRUE.equals(args.get("activate")))));
    }

    private static WorkerRoot root(Map<String,Object> args) {
        return new WorkerRoot(Path.of((String)args.get("root")));
    }

    private static String defaultSource(Map<String,Object> args) {
        return (String)args.getOrDefault("default_source",CatalogLocation.defaultSource());
    }

    private record SourceEdit(String address, String previous, boolean makeDefault) {
        void save(List<String> sources) {
            String canonical = CatalogLocation.root(address);
            int duplicate = -1;
            for (int i = 0; i < sources.size(); i++) {
                try {
                    if (canonical.equals(CatalogLocation.root(sources.get(i)))) { duplicate = i; break; }
                } catch (IllegalArgumentException invalid) { /* allow repairing an invalid saved URL */ }
            }
            int position = duplicate;
            if (previous != null) {
                position = sources.indexOf(previous);
                if (position < 0) throw new IllegalArgumentException("The catalog source no longer exists");
                if (duplicate >= 0 && duplicate != position)
                    throw new IllegalArgumentException("The catalog source already exists");
                sources.set(position, address);
            } else if (position < 0) {
                position = sources.size();
                sources.add(address);
            }
            if (makeDefault) sources.add(0, sources.remove(position));
        }
    }

    public CompletableFuture<Map<String,Object>> saveSource(Map<String,Object> args) {
        return jobs.io(() -> {
            if (!(args.getOrDefault("make_default",false) instanceof Boolean makeDefault))
                throw new IllegalArgumentException("make_default must be boolean");
            var edit = new SourceEdit(address(args.get("source")), (String)args.get("previous"), makeDefault);
            var saved = edit(root(args), sources -> {
                if (sources.isEmpty()) sources.add(defaultSource(args));
                edit.save(sources);
            });
            return Map.of("value", Map.of("sources", saved));
        });
    }

    public CompletableFuture<Map<String,Object>> removeSource(Map<String,Object> args) {
        return jobs.io(() -> {
            String source = address(args.get("source"));
            var saved = edit(root(args), sources -> sources.removeIf(source::equals));
            return Map.of("value", Map.of("sources",saved,"removed",source));
        });
    }

    private static String address(Object source) {
        if (!(source instanceof String s) || s.isBlank() || s.strip().codePoints().anyMatch(Character::isISOControl))
            throw new IllegalArgumentException("A catalog source address is required");
        return s.strip();
    }

    private static List<String> addresses(Map<String,Object> settings) {
        return ((List<?>)settings.get("sources")).stream().map(String.class::cast).toList();
    }

    private List<String> edit(WorkerRoot guard, Consumer<List<String>> change) throws IOException {
        Path file = LocalFileEvidence.checked(guard.checked(),".state/config.json");
        try (var lock = RootFileLock.acquire(file.resolveSibling("config.json.lock"))) {
            guard.checked();
            var sources = new ArrayList<>(addresses(settings.readAt(file)));
            change.accept(sources);
            settings.writeAt(file,Map.of("sources",sources));
            return sources;
        }
    }

    public Map<String,Object> refresh(WorkerRoot guard, Object requested, String defaultSource,
                                       boolean activate) throws IOException {
        return refresh(guard, requested, defaultSource, activate, null);
    }

    public Map<String,Object> refresh(WorkerRoot guard, Object requested, String defaultSource,
                                       boolean activate, BiConsumer<Double, String> progress) throws IOException {
        Path file = LocalFileEvidence.checked(guard.checked(),".state/config.json");
        var sources = addresses(settings.readAt(file));
        String source = address(requested == null || "".equals(requested)
                ? sources.isEmpty() ? defaultSource : sources.get(0) : requested);
        var options = CatalogLocation.sync(source, CatalogLocation.root(defaultSource), Map.of());
        Map<String,Object> result;
        try {
            result = mirrors.sync(guard.checked(),options,progress);
        } catch (IOException | RuntimeException failure) {
            try {
                record(guard,file,source,false,Map.of("status","catalog_unavailable",
                        "error",Objects.toString(failure.getMessage(),"Catalog unavailable")));
            } catch (IOException | RuntimeException secondary) { failure.addSuppressed(secondary); }
            throw failure;
        }
        if (progress != null) progress.accept(0.98, "保存记录 · 正在更新同步状态");
        var summary = new LinkedHashMap<String,Object>();
        for (String key : List.of("added","updated","removed","hidden","unchanged"))
            if (result.containsKey(key)) summary.put(key,result.get(key));
        record(guard,file,source,activate,Map.of("status","catalog_available","result",summary));
        return result;
    }

    private void record(WorkerRoot guard, Path file, String source, boolean activate, Map<String,Object> check)
            throws IOException {
        guard.checked();
        try (var lock = RootFileLock.acquire(file.resolveSibling("config.json.lock"))) {
            guard.checked();
            var saved = settings.readAt(file);
            var checks = new HashMap<>((Map<String,Object>)saved.get("source_checks"));
            var entry = new LinkedHashMap<>(check);
            entry.put("checked_at",Instant.now().toString());
            checks.put(source,entry);
            var updates = new LinkedHashMap<String,Object>();
            updates.put("source_checks",checks);
            if (activate) {
                var sources = new ArrayList<>(addresses(saved));
                sources.removeIf(source::equals);
                sources.add(0,source);
                updates.put("sources",sources);
            }
            settings.writeAt(file,updates);
        }
    }
}
