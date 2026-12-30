package org.freequantdb.modules.catalog.service;

import org.freequantdb.modules.catalog.model.CatalogLocation;
import org.freequantdb.modules.jobs.JobContext;
import org.freequantdb.modules.jobs.JobHandler;
import org.freequantdb.modules.jobs.JobScheduler;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Owns {@code catalog_refresh} background job execution within {@code modules.catalog}. */
@Component
public class CatalogRefreshJobHandler implements JobHandler {
    private final CatalogSources sources;

    public CatalogRefreshJobHandler(CatalogSources sources) {
        this.sources = sources;
    }

    @Override
    public String kind() {
        return JobScheduler.Kind.catalog_refresh.name();
    }

    @Override
    public Object execute(JobContext context, Map<String, Object> payload) throws Exception {
        var full = sources.refresh(context.root(), payload.get("source"), CatalogLocation.defaultSource(), false,
                context::report);
        return compact(full);
    }

    /** Store a bounded summary in service_jobs instead of megabytes of unchanged catalog entries. */
    private static Map<String, Object> compact(Map<String, Object> full) {
        if (full == null) return Map.of();
        var summary = new LinkedHashMap<String, Object>();
        for (String key : List.of("source", "transport"))
            if (full.get(key) != null) summary.put(key, full.get(key));
        for (String key : List.of("added", "updated", "removed", "hidden")) {
            Object value = full.get(key);
            if (value instanceof List<?> list) {
                summary.put(key, list.size() <= 100 ? list : list.size());
            } else if (value != null) {
                summary.put(key, value);
            }
        }
        if (full.get("datasets") instanceof List<?> datasets) summary.put("datasets_count", datasets.size());
        if (full.get("packages") instanceof List<?> packages) summary.put("packages_count", packages.size());
        return summary;
    }
}
