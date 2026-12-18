package org.freequantdb.modules.download.dto;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.NotBlank;
import java.util.List;

/** The client may supply one task ID or an ordered batch, never both. */
public record TaskCommand(@NotNull Operation operation, String id, List<@NotBlank String> ids) {
    public enum Operation { pause, resume, retry, cancel }

    public TaskCommand {
        if ((id == null) == (ids == null)) throw new IllegalArgumentException("Expected either id or ids");
        ids = id == null ? List.copyOf(ids) : List.of(id);
        if (ids.isEmpty() || ids.stream().anyMatch(String::isBlank))
            throw new IllegalArgumentException("Expected non-empty task IDs");
    }
}
