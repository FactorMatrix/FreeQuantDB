package org.freequantdb.modules.catalog.service;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.modules.catalog.repository.DatasetCompanionRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DatasetSchemaServiceTest {
    private final ObjectMapper mapper = new ObjectMapper();
    private final DatasetSchemaService service =
            new DatasetSchemaService(mapper, new DatasetCompanionRepository(), new AsyncOperations());

    private void write(Path root, String scope, String file, String content) throws Exception {
        Path dir = root.resolve("catalog").resolve(scope);
        Files.createDirectories(dir);
        Files.writeString(dir.resolve(file), content);
    }

    @Test
    void validatesFlatNestedGroupedArrayAndStateDefaults(@TempDir Path root) throws Exception {
        // Third-party custom dataset with flat, array, struct, JSON nested fields, groups and state defaults.
        String scope = "acme/widget/telemetry/by-event";
        write(root, scope, "schema.json", """
                {
                  "schema_version": 1,
                  "groups": { "basic": "Basic", "metrics": "Metrics" },
                  "fields": {
                    "id": { "type": "string", "description": "Widget id", "nullable": false, "group": "basic" },
                    "ts": { "type": "timestamp", "description": "Event time", "group": "basic" },
                    "tags": { "type": "list", "description": "Tags", "items": { "type": "string" } },
                    "payload": {
                      "type": "string",
                      "logical_type": "json",
                      "description": "Nested payload",
                      "group": "metrics",
                      "fields": {
                        "is_active": { "type": "boolean", "description": "Active flag" },
                        "reading": {
                          "type": "object",
                          "fields": {
                            "value": { "type": "number", "unit": "kPa" }
                          }
                        }
                      }
                    }
                  }
                }
                """);
        write(root, scope, "state.json", """
                { "schema_version": 1, "default_state": { "payload.is_active": false } }
                """);
        write(root, scope, "README.md", "# Telemetry");

        var view = service.resolve(
                root, scope, List.of("id", "ts", "tags", "payload"),
                Map.of("id", "string", "ts", "timestamp[us, tz=UTC]", "tags", "list<string>", "payload", "utf8"));
        assertEquals("ok", view.status());
        assertEquals(1, view.schemaVersion());
        assertTrue(view.physicalVerified());
        assertTrue(view.hasReadme());
        assertTrue(view.warnings().isEmpty(), () -> String.valueOf(view.warnings()));
        assertEquals(Boolean.FALSE, view.defaultState().get("payload.is_active"));
        assertEquals("Basic", view.fields().get(0).groupLabel());
        assertEquals("string", view.fields().get(2).items().type());
        assertEquals("kPa", view.fields().get(3).fields().get(1).fields().get(0).unit());
    }

    @Test
    void handlesMissingMalformedUnsupportedAndAmbiguousState(@TempDir Path root) throws Exception {
        String missingScope = "demo/a/b/1d";
        var missing = service.resolve(root, missingScope, List.of("instrument", "trading_date"), Map.of());
        assertEquals("missing", missing.status());
        assertFalse(missing.physicalVerified());
        assertEquals(2, missing.fields().size());

        String badScope = "demo/a/bad/1d";
        write(root, badScope, "schema.json", "{not valid json");
        var invalid = service.resolve(root, badScope, List.of("instrument"), Map.of());
        assertEquals("invalid", invalid.status());
        assertNotNull(invalid.error());

        String verScope = "demo/a/ver/1d";
        write(root, verScope, "schema.json", """
                { "schema_version": 99, "fields": { "instrument": { "type": "string" } } }
                """);
        var unsupported = service.resolve(root, verScope, List.of("instrument"), Map.of());
        assertEquals("unsupported_version", unsupported.status());
        assertEquals(99, unsupported.schemaVersion());

        String ambigScope = "demo/a/ambig/1d";
        write(root, ambigScope, "schema.json", """
                {
                  "schema_version": 1,
                  "fields": {
                    "a": { "type": "struct", "fields": { "flag": { "type": "boolean" } } },
                    "b": { "type": "struct", "fields": { "flag": { "type": "boolean" } } }
                  }
                }
                """);
        write(root, ambigScope, "state.json", """
                { "schema_version": 1, "default_state": { "flag": false } }
                """);
        var ambig = service.resolve(root, ambigScope, List.of("a", "b"), Map.of());
        assertEquals("ok", ambig.status());
        assertTrue(ambig.defaultState().isEmpty());
        assertTrue(ambig.warnings().stream().anyMatch(w -> w.contains("歧义")));
    }

    @Test
    void allElevenRepositoryCatalogSchemasAreValid() throws Exception {
        Path repoRoot = Path.of("..").toAbsolutePath().normalize();
        Path catalogRoot = repoRoot.resolve("catalog");
        int validated = 0;
        try (var stream = Files.walk(catalogRoot, 5)) {
            var schemaFiles = stream
                    .filter(p -> p.getFileName().toString().equals("schema.json"))
                    .sorted()
                    .toList();
            for (Path schemaFile : schemaFiles) {
                String scope = catalogRoot.relativize(schemaFile.getParent()).toString();
                var index = mapper.readTree(schemaFile.getParent().resolve("index.json").toFile());
                var fields = new java.util.ArrayList<String>();
                index.get("fields").forEach(n -> fields.add(n.asText()));
                var view = service.resolve(repoRoot, scope, fields, Map.of());
                assertEquals("ok", view.status(), () -> scope + ": " + view.error());
                assertTrue(view.warnings().isEmpty(), () -> scope + ": " + view.warnings());
                assertEquals(fields.size(), view.fields().size(), scope);
                if (scope.equals("cn/stock/info/event")) {
                    assertEquals(Boolean.FALSE, view.defaultState().get("events.is_st"));
                    assertEquals(Boolean.FALSE, view.defaultState().get("events.is_suspended"));
                }
                if (scope.equals("cn/stock/finance/statement")) {
                    assertEquals(4, view.groups().size());
                    assertEquals(304, view.fields().size());
                }
                validated++;
            }
        }
        assertEquals(11, validated);
    }
}
