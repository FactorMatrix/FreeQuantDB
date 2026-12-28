package org.freequantdb.modules.validation.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import java.util.LinkedHashMap;
import java.util.Map;

public record CheckRequest(@NotBlank String dataset, String frequency,
                           @JsonProperty("start_date") String first, @JsonProperty("end_date") String last,
                           Integer year, Integer month, String granularity, boolean deep) {
    public Map<String,Object> options() {
        String valid = org.freequantdb.modules.catalog.model.CatalogManifest.validateScope(dataset);
        String[] parts = valid.split("/", -1);
        var result = new LinkedHashMap<String,Object>();
        if (parts.length == 4 && frequency != null && !frequency.isBlank() && !frequency.equals(parts[3])) {
            throw new IllegalArgumentException("Conflicting frequencies");
        }
        if (parts.length == 4) {
            result.put("dataset", String.join("/", parts[0], parts[1], parts[2]));
            result.put("frequency", parts[3]);
            result.put("scope", valid);
        } else {
            result.put("dataset", valid);
            result.put("frequency", frequency == null || frequency.isBlank() ? null : frequency);
            result.put("scope", frequency == null || frequency.isBlank() ? valid : valid + "/" + frequency);
        }
        result.put("start_date",first);
        result.put("end_date",last);
        result.put("year",year);
        result.put("month",month);
        result.put("granularity",granularity);
        result.put("deep",deep);
        return result;
    }
}
