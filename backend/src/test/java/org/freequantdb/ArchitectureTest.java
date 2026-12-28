package org.freequantdb;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.spi.ToolProvider;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Automated bytecode architecture verification using {@code jdeps}.
 * Enforces strict acyclicity, module boundaries, infrastructure isolation,
 * generic job scheduling, validation independence, and zero cross-module repository access.
 */
class ArchitectureTest {
    private static final Pattern EDGE = Pattern.compile(
            "\\s+org\\.freequantdb\\.([\\w.$]+)\\s+-> org\\.freequantdb\\.([\\w.$]+)\\s+.*");

    private static String module(String type) {
        var parts = type.split("\\.");
        return switch (parts[0]) {
            case "modules", "infrastructure", "interfaces" -> parts[0] + "." + parts[1];
            default -> parts[0];
        };
    }

    private record RawEdge(String sourceType, String targetType, String sourceModule, String targetModule) {}

    private static List<RawEdge> scanBytecode() throws Exception {
        var classes = Path.of(CoreApplication.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        var output = new StringWriter();
        var writer = new PrintWriter(output);
        int status = ToolProvider.findFirst("jdeps").orElseThrow().run(writer, writer,
                "--ignore-missing-deps", "-verbose:class", "-filter:none", classes.toString());
        assertEquals(0, status, output::toString);
        var result = new ArrayList<RawEdge>();
        output.toString().lines().map(EDGE::matcher).filter(m -> m.matches()).forEach(m -> {
            String srcType = m.group(1), dstType = m.group(2);
            String srcMod = module(srcType), dstMod = module(dstType);
            if (!srcMod.equals(dstMod) && !srcMod.equals("CoreApplication")) {
                result.add(new RawEdge(srcType, dstType, srcMod, dstMod));
            }
        });
        return result;
    }

    @Test
    void modulesAreAcyclicAndRespectStrictArchitecturalBoundaries() throws Exception {
        var rawEdges = scanBytecode();
        Map<String, Set<String>> edges = new HashMap<>();
        var violations = new ArrayList<String>();

        for (var e : rawEdges) {
            edges.computeIfAbsent(e.sourceModule(), ignored -> new LinkedHashSet<>()).add(e.targetModule());

            // 1. Business modules and runtime must never depend on external interfaces (HTTP, CLI, SDK, MCP).
            if ((e.sourceModule().startsWith("modules.") || e.sourceModule().equals("runtime"))
                    && e.targetModule().startsWith("interfaces.")) {
                violations.add("Reverse interface dependency: " + e.sourceType() + " -> " + e.targetType());
            }

            // 2. Core business modules must never depend on modules.workbench.
            if (e.sourceModule().startsWith("modules.")
                    && !e.sourceModule().equals("modules.workbench")
                    && e.targetModule().equals("modules.workbench")) {
                violations.add("Core module depends on workbench: " + e.sourceType() + " -> " + e.targetType());
            }

            // 3. Infrastructure must never depend on concrete business modules.
            if (e.sourceModule().startsWith("infrastructure.")
                    && e.targetModule().startsWith("modules.")) {
                violations.add("Infrastructure depends on business module: " + e.sourceType() + " -> " + e.targetType());
            }

            // 4. Catalog must remain market-agnostic (zero dependency on modules.market).
            if (e.sourceModule().equals("modules.catalog") && e.targetModule().equals("modules.market")) {
                violations.add("Catalog depends on market rules: " + e.sourceType() + " -> " + e.targetType());
            }

            // 5. Storage must not depend on seeding or download.
            if (e.sourceModule().equals("modules.storage")
                    && Set.of("modules.seeding", "modules.download").contains(e.targetModule())) {
                violations.add("Storage depends on seeding/download: " + e.sourceType() + " -> " + e.targetType());
            }

            // 6. Validation must not depend on download, seeding, query, storage, or maintenance.
            if (e.sourceModule().equals("modules.validation")
                    && Set.of("modules.download", "modules.seeding", "modules.query",
                            "modules.storage", "modules.maintenance").contains(e.targetModule())) {
                violations.add("Validation boundary violation: " + e.sourceType() + " -> " + e.targetType());
            }

            // 7. JobScheduler/modules.jobs must never depend on any concrete business module.
            if (e.sourceModule().equals("modules.jobs") && e.targetModule().startsWith("modules.")) {
                violations.add("Jobs module depends on concrete business module: " + e.sourceType() + " -> " + e.targetType());
            }

            // 8. Zero cross-module direct access to another module's repository package.
            if (e.targetType().contains(".repository.")) {
                violations.add("Cross-module repository access: " + e.sourceType() + " -> " + e.targetType());
            }
        }

        assertTrue(violations.isEmpty(), () -> "Architecture boundary violations:\n  " + String.join("\n  ", violations));
        assertTrue(edges.containsKey("runtime") && edges.containsKey("modules.subscription")
                && edges.containsKey("modules.validation"), "Missing expected module graph");

        // 9. Strictly acyclic module graph.
        var done = new LinkedHashSet<String>();
        for (var name : edges.keySet()) visit(name, edges, done, new LinkedHashSet<>());
    }

    private static void visit(String name, Map<String, Set<String>> edges, Set<String> done, Set<String> path) {
        if (done.contains(name)) return;
        assertTrue(path.add(name), () -> "Cycle detected: " + String.join(" -> ", path) + " -> " + name);
        for (var next : edges.getOrDefault(name, Set.of())) visit(next, edges, done, path);
        path.remove(name);
        done.add(name);
    }
}
