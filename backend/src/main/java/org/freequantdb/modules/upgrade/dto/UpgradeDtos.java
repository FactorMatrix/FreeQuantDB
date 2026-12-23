package org.freequantdb.modules.upgrade.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.Pattern;

/** Typed DTOs shared by HTTP, CLI, and service layers of the upgrade module. */
public final class UpgradeDtos {
    private UpgradeDtos() {}

    public record ReleaseInfo(
            String version,
            String tag,
            boolean prerelease,
            @JsonProperty("published_at") String publishedAt,
            @JsonProperty("release_url") String releaseUrl,
            @JsonProperty("release_notes") String releaseNotes,
            @JsonProperty("release_json_url") String releaseJsonUrl) {}

    public record UpgradeStartRequest(
            @Pattern(regexp = "^[0-9]+\\.[0-9]+\\.[0-9]+(?:[-.]?[a-zA-Z0-9.-]+)?$") String version,
            String channel) {}

    public record UpgradeSettingsRequest(
            String channel,
            @JsonProperty("auto_upgrade") Boolean autoUpgrade) {}
}
