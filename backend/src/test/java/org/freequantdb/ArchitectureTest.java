package org.freequantdb;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.spi.ToolProvider;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/** Check actual bytecode dependencies (including same-package and fully qualified references). */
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

    @Test
    void modulesAreAcyclicAndServicesDoNotCallSdk() throws Exception {
        var classes = Path.of(CoreApplication.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        var output = new StringWriter();
        var writer = new PrintWriter(output);
        int status = ToolProvider.findFirst("jdeps").orElseThrow().run(writer, writer,
                "--ignore-missing-deps", "-verbose:class", "-filter:none", classes.toString());
        assertEquals(0, status, output::toString);
        Map<String, Set<String>> edges = new HashMap<>();
        output.toString().lines().map(EDGE::matcher).filter(m -> m.matches()).forEach(m -> {
            String source = module(m.group(1)), target = module(m.group(2));
            if (source.equals(target) || source.equals("CoreApplication")) return;
            if (source.equals("runtime") || source.startsWith("modules."))
                assertNotEquals("interfaces.sdk", target, m::group);
            edges.computeIfAbsent(source, ignored -> new LinkedHashSet<>()).add(target);
        });
        assertTrue(edges.containsKey("runtime") && edges.containsKey("modules.subscription"), "Missing class graph");
        var done = new LinkedHashSet<String>();
        for (var name : edges.keySet()) visit(name, edges, done, new LinkedHashSet<>());
    }

    private static void visit(String name, Map<String, Set<String>> edges, Set<String> done, Set<String> path) {
        if (done.contains(name)) return;
        assertTrue(path.add(name), () -> String.join(" -> ", path) + " -> " + name);
        for (var next : edges.getOrDefault(name, Set.of())) visit(next, edges, done, path);
        path.remove(name);
        done.add(name);
    }
}
