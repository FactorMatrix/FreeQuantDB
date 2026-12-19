package org.freequantdb.modules.transfer.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;
import java.util.List;
import org.freequantdb.infrastructure.network.ListenAddress;

/** Null options inherit the selected data root's policy. */
public record ProviderRequest(boolean auto, List<@NotBlank String> datasets,
        @JsonProperty("start_date") String first, @JsonProperty("end_date") String last,
        @PositiveOrZero @JsonProperty("upload_limit") Integer uploadLimit,
        @JsonProperty("seed_old_versions") Boolean keepOld,
        @Positive @JsonProperty("parent_pid") Long parentPid, String listen) {
    public ProviderRequest {
        if (auto && (datasets != null || first != null || last != null || uploadLimit != null
                || keepOld != null || parentPid != null || listen != null))
            throw new IllegalArgumentException("Automatic seeding uses the saved provider settings");
        if (listen != null) listen = ListenAddress.parse(listen).toString();
        if (datasets != null) datasets = List.copyOf(datasets);
    }
}
