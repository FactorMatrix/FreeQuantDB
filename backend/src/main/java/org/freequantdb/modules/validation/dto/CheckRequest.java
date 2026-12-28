package org.freequantdb.modules.validation.dto;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import java.util.LinkedHashMap;
import java.util.Map;

public record CheckRequest(@NotBlank @JsonAlias("dataset") String scope,
                           @JsonProperty("start_date") String first, @JsonProperty("end_date") String last,
                           Integer year, Integer month, String granularity, boolean deep) {
    public Map<String,Object> options() {
        String valid = org.freequantdb.modules.catalog.model.CatalogManifest.validateScope(scope);
        var result = new LinkedHashMap<String,Object>();
        result.put("scope", valid);
        result.put("start_date", first);
        result.put("end_date", last);
        result.put("year", year);
        result.put("month", month);
        result.put("granularity", granularity);
        result.put("deep", deep);
        return result;
    }
}
