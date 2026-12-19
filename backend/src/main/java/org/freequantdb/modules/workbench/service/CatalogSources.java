package org.freequantdb.modules.workbench.service;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.modules.catalog.service.DatasetManagement;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.sqlite.RootFileLock;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.CatalogLocation;
import org.freequantdb.modules.settings.service.RootSettings;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;

/** Share source selection, synchronization and status recording across jobs and interactive requests. */
@Service
@SuppressWarnings("unchecked")
public final class CatalogSources {
    private final CatalogMirrorSync mirrors;
    private final RootSettings settings;
    private final DatasetManagement datasets;
    private final AsyncOperations jobs;

    public CatalogSources(CatalogMirrorSync mirrors, RootSettings settings, DatasetManagement datasets, AsyncOperations jobs) {
        this.mirrors = mirrors;
        this.settings = settings;
        this.datasets = datasets;
        this.jobs = jobs;
    }

    @SdkOperation("catalog.refresh")
    public CompletableFuture<Map<String,Object>> catalogRefresh(Map<String,Object> args) {
        return catalogSources(Step.REFRESH, args);
    }

    public CompletableFuture<Map<String,Object>> saveSource(Map<String,Object> args) {
        return catalogSources(Step.SAVE_SOURCE, args);
    }

    public CompletableFuture<Map<String,Object>> removeSource(Map<String,Object> args) {
        return catalogSources(Step.REMOVE_SOURCE, args);
    }

    private enum Step {
        REFRESH, SAVE_SOURCE, REMOVE_SOURCE
    }

    private CompletableFuture<Map<String,Object>> catalogSources(Step operation, Map<String,Object> args) {
        var guard = new WorkerRoot(Path.of((String)args.get("root")));
        return jobs.submit(() -> {
            try {
                String defaultSource = (String)args.getOrDefault("default_source",CatalogLocation.defaultSource());
                var result = (operation == Step.REFRESH)
                        ? refresh(guard,args.get("source"),defaultSource,Boolean.TRUE.equals(args.get("activate")))
                        : edit(guard,operation,args,defaultSource);
                return Map.of("value",result);
            } catch (IOException e) { throw new UncheckedIOException(e.getMessage(),e); }
        });
    }

    private static String address(Object source) {
        if (!(source instanceof String s) || s.isBlank() || s.strip().codePoints().anyMatch(Character::isISOControl))
            throw new IllegalArgumentException("A catalog source address is required");
        return s.strip();
    }

    private Map<String,Object> edit(WorkerRoot guard, Step operation, Map<String,Object> args,
                                    String defaultSource) throws IOException {
        Path file = LocalFileEvidence.checked(guard.checked(),".state/config.json");
        String source = address(args.get("source"));
        try (var lock = RootFileLock.acquire(file.resolveSibling("config.json.lock"))) {
            guard.checked();
            var saved = settings.readAt(file);
            var sources = (List<String>)saved.get("sources");
            var changes = new HashMap<String,Object>();
            changes.put("source",source);
            boolean remove = (operation == Step.REMOVE_SOURCE);
            if (!remove) {
                if (!(args.getOrDefault("make_default",false) instanceof Boolean makeDefault))
                    throw new IllegalArgumentException("make_default must be boolean");
                if (sources.isEmpty()) sources = List.of(defaultSource);
                changes.put("make_default",makeDefault);
                changes.put("previous",args.get("previous"));
                changes.put("root",CatalogLocation.root(source));
                changes.put("roots",sources.stream().map(s -> {
                    try { return CatalogLocation.root(s); }
                    catch (IllegalArgumentException invalid) { return null; }
                }).toList());
            }
            changes.put("action",remove ? "remove" : "save");
            changes.put("sources",sources);
            var list = datasets.datasetSource(changes);
            settings.writeAt(file,Map.of("sources",list));
            return remove ? Map.of("sources",list,"removed",source) : Map.of("sources",list);
        }
    }

    public Map<String,Object> refresh(WorkerRoot guard, Object requested, String defaultSource,
                                       boolean activate) throws IOException {
        Path file = LocalFileEvidence.checked(guard.checked(),".state/config.json");
        var sources = (List<String>)settings.readAt(file).get("sources");
        String source = address(requested == null || "".equals(requested)
                ? sources.isEmpty() ? defaultSource : sources.get(0) : requested);
        var options = CatalogLocation.sync(guard.checked().toString(),source,CatalogLocation.root(defaultSource));
        Map<String,Object> result;
        try {
            result = mirrors.sync(guard.checked(),options);
        } catch (IOException | RuntimeException failure) {
            try {
                record(guard,file,source,false,Map.of("status","catalog_unavailable",
                        "error",Objects.toString(failure.getMessage(),"Catalog unavailable")));
            } catch (IOException | RuntimeException secondary) { failure.addSuppressed(secondary); }
            throw failure;
        }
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
            if (activate) updates.put("sources",datasets.datasetSource(Map.of(
                    "action","activate","source",source,"sources",saved.get("sources"))));
            settings.writeAt(file,updates);
        }
    }
}
