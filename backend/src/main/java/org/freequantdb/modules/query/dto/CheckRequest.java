package org.freequantdb.modules.query.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import java.util.LinkedHashMap;
import java.util.Map;

public record CheckRequest(@NotBlank String dataset, String frequency,
                           @JsonProperty("start_date") String first, @JsonProperty("end_date") String last,
                           Integer year, Integer month, String granularity, boolean deep) {
    public Map<String,Object> options() {
        String[] parts = dataset.split("/", -1);
        if (parts.length < 3 || parts.length > 4 || java.util.Arrays.stream(parts).anyMatch(String::isBlank))
            throw new IllegalArgumentException("Expected a dataset path with optional frequency");
        if (parts.length == 4 && frequency != null && !frequency.equals(parts[3]))
            throw new IllegalArgumentException("Conflicting frequencies");
        var result = new LinkedHashMap<String,Object>();
        result.put("dataset", String.join("/",parts[0],parts[1],parts[2]));
        result.put("frequency",parts.length == 4 ? parts[3] : frequency);
        result.put("start_date",first);
        result.put("end_date",last);
        result.put("year",year);
        result.put("month",month);
        result.put("granularity",granularity);
        result.put("deep",deep);
        return result;
    }
}
