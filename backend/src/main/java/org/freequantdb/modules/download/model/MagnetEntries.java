package org.freequantdb.modules.download.model;

import org.freequantdb.infrastructure.metainfo.MagnetParser;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.storage.model.EntryContract;

import org.springframework.stereotype.Service;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Construct the inventory entry for a shared catalog identity before local bytes arrive. */
@Service
public class MagnetEntries {

    @SdkOperation("manifest.magnet_entry")
    public Object magnetEntry(Map<String,Object> args) {
        String scope = CatalogManifest.scopeOf(args);
        var result = scope != null
                ? forScope(scope, (String)args.get("period"), (String)args.get("magnet"), (String)args.get("frequency"))
                : entry((String)args.get("dataset"), (String)args.get("frequency"), (String)args.get("period"),
                        (String)args.get("magnet"));
        result.put("source", args.get("source"));
        result.put("synthetic", args.get("synthetic"));
        return result;
    }

    public static Map<String,Object> fromPackage(Map<String,Object> pack) {
        String scope = CatalogManifest.requireScope(pack);
        String freq = pack.get("frequency") instanceof String f ? f : "";
        var row = forScope(scope, (String)pack.get("period"), (String)pack.get("magnet"), freq);
        row.put("size",pack.get("size_bytes"));
        EntryContract.validateMagnet(row);
        return row;
    }

    public static Map<String,Object> forScope(String scope, String period, String magnet, String frequency) {
        String valid = CatalogManifest.validateScope(scope);
        String freq = frequency == null ? "" : frequency;
        var range = CatalogManifest.bounds(period);
        String start = range.start().toString();
        var row = new LinkedHashMap<String,Object>();
        row.put("dataset", valid);
        row.put("frequency", freq);
        row.put("scope", valid);
        row.put("period", period);
        row.put("period_kind", range.kind());
        row.put("trading_date", start);
        row.put("start_date", start);
        row.put("end_date", range.end().toString());
        row.put("file", "data/" + CatalogManifest.filePath(valid, period));
        row.put("magnet", magnet);
        row.put("info_hash", MagnetParser.parse(magnet).identity());
        for (String field : List.of("size","sha256","rows","symbols","timezone","source","license","synthetic","published_at"))
            row.put(field, null);
        row.put("schema_version", 2);
        row.put("format_version", 2);
        row.put("version", 1);
        row.put("torrent_format", "v1");
        row.put("trading_days", List.of());
        row.put("daily_sources", Map.of());
        row.put("day_groups", Map.of());
        row.put("schema_hash", "");
        row.put("complete", false);
        row.put("as_of", "");
        return row;
    }

    public static Map<String,Object> entry(String dataset, String frequency, String period, String magnet) {
        var range = CatalogManifest.bounds(period);
        String start = range.start().toString();
        var row = new LinkedHashMap<String,Object>();
        String freq = frequency == null ? "" : frequency;
        String scope = CatalogManifest.validateScope(freq.isEmpty() ? dataset : dataset + "/" + freq);
        row.put("dataset", dataset);
        row.put("frequency", freq);
        row.put("scope", scope);
        row.put("period", period);
        row.put("period_kind", range.kind());
        row.put("trading_date", start);
        row.put("start_date", start);
        row.put("end_date", range.end().toString());
        row.put("file", "data/" + CatalogManifest.filePath(scope, period));
        row.put("magnet", magnet);
        row.put("info_hash", MagnetParser.parse(magnet).identity());
        for (String field : List.of("size","sha256","rows","symbols","timezone","source","license","synthetic","published_at"))
            row.put(field, null);
        row.put("schema_version", 2);
        row.put("format_version", 2);
        row.put("version", 1);
        row.put("torrent_format", "v1");
        row.put("trading_days", List.of());
        row.put("daily_sources", Map.of());
        row.put("day_groups", Map.of());
        row.put("schema_hash", "");
        row.put("complete", false);
        row.put("as_of", "");
        return row;
    }
}
