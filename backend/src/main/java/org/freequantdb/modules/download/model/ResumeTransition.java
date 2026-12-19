package org.freequantdb.modules.download.model;

import java.util.Set;

public record ResumeTransition(Set<String> from, String status, String reason) {
    public ResumeTransition {
        from = Set.copyOf(from);
    }
}
