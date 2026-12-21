package org.freequantdb.modules.catalog.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.modules.catalog.dto.DatasetSchemaDefinition.DatasetSchemaView;
import org.freequantdb.modules.catalog.repository.DatasetCompanionRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DatasetSchemaServiceTest {
    private static DatasetSchemaService newService() {
        return new DatasetSchemaService(
                new ObjectMapper(),
                new DatasetCompanionRepository(),
                new AsyncOperations());
    }

    @Test
    void supportsDeepNestedGroupsJsonFieldsArraysMapsAndStateV2Pointers(@TempDir Path root) throws Exception {
        String scope = "custom/deep/nested/1d";
        Path dir = root.resolve("catalog").resolve(scope);
        Files.createDirectories(dir);

        // 5-level nested groups (exceeds any hardcoded 1-3 limit)
        Files.writeString(dir.resolve("schema.json"), """
                {
                  "schema_version": 1,
                  "groups": {
                    "l1": {
                      "label": "Level 1",
                      "groups": {
                        "l2": {
                          "label": "Level 2",
                          "groups": {
                            "l3": {
                              "label": "Level 3",
                              "groups": {
                                "l4": {
                                  "label": "Level 4",
                                  "groups": {
                                    "l5": { "label": "Level 5" }
                                  }
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                  },
                  "fields": {
                    "id": { "label": "ID", "description": "Identifier", "type": "string", "nullable": false, "group": "l1.l2.l3.l4.l5" },
                    "events": {
                      "description": "JSON event payload",
                      "type": "string",
                      "logical_type": "json",
                      "fields": {
                        "flag": { "description": "Boolean flag", "type": "boolean" },
                        "tags": {
                          "description": "Tag list",
                          "type": "array",
                          "items": { "description": "Single tag", "type": "string" }
                        },
                        "meta": {
                          "description": "String map",
                          "type": "map",
                          "keys": { "description": "Map key", "type": "string" },
                          "values": { "description": "Map value", "type": "number" }
                        }
                      }
                    },
                    "is_active": { "description": "Top-level active flag", "type": "boolean" }
                  }
                }
                """, StandardCharsets.UTF_8);

        Files.writeString(dir.resolve("state.json"), """
                {
                  "schema_version": 2,
                  "baseline_date": "2025-01-01",
                  "default_state": {
                    "/events/flag": false,
                    "/is_active": true
                  }
                }
                """, StandardCharsets.UTF_8);

        DatasetSchemaService svc = newService();
        DatasetSchemaView view = svc.resolve(root, scope,
                List.of("id", "events", "is_active"),
                Map.of("id", "string", "events", "string", "is_active", "bool"));

        assertEquals("ok", view.status());
        assertEquals(2, view.stateVersion());
        assertEquals("2025-01-01", view.baselineDate());
        assertTrue(view.physicalVerified());
        assertEquals("Level 5", view.groupLabels().get("l1.l2.l3.l4.l5"));
        assertEquals(false, view.defaultState().get("/events/flag"));
        assertEquals(true, view.defaultState().get("/is_active"));
        assertEquals(false, view.fields().get(1).fields().get(0).defaultValue());
        assertEquals("string", view.fields().get(1).fields().get(1).items().type());
        assertEquals("number", view.fields().get(1).fields().get(2).values().type());
        assertTrue(view.warnings().isEmpty(), () -> "Unexpected warnings: " + view.warnings());
    }

    @Test
    void rejectsInvalidGroupPathMutuallyExclusiveSubstructuresAndUnsupportedVersions(@TempDir Path root) throws Exception {
        DatasetSchemaService svc = newService();

        // Missing schema.json falls back cleanly
        DatasetSchemaView missing = svc.resolve(root, "demo/empty/base/1d", List.of("a", "b"), Map.of());
        assertEquals("missing", missing.status());
        assertEquals(List.of("a", "b"), missing.fieldOrder());

        // Unsupported version
        Path badVer = root.resolve("catalog/demo/ver/base/1d");
        Files.createDirectories(badVer);
        Files.writeString(badVer.resolve("schema.json"), """
                {"schema_version": 99, "fields": {"a": {"description": "x"}}}
                """, StandardCharsets.UTF_8);
        DatasetSchemaView verView = svc.resolve(root, "demo/ver/base/1d", List.of("a"), Map.of());
        assertEquals("unsupported_version", verView.status());
        assertEquals(99, verView.schemaVersion());
        assertNotNull(verView.error());

        // Unknown group path
        Path badGroup = root.resolve("catalog/demo/grp/base/1d");
        Files.createDirectories(badGroup);
        Files.writeString(badGroup.resolve("schema.json"), """
                {"schema_version": 1, "groups": {"a": {"label": "A"}}, "fields": {"x": {"description": "x", "group": "a.missing"}}}
                """, StandardCharsets.UTF_8);
        DatasetSchemaView grpView = svc.resolve(root, "demo/grp/base/1d", List.of("x"), Map.of());
        assertEquals("invalid", grpView.status());
        assertFalse(grpView.error().isBlank());

        // Mutually exclusive fields + items
        Path badMutex = root.resolve("catalog/demo/mtx/base/1d");
        Files.createDirectories(badMutex);
        Files.writeString(badMutex.resolve("schema.json"), """
                {"schema_version": 1, "fields": {"x": {"description": "x", "fields": {}, "items": {"description": "i"}}}}
                """, StandardCharsets.UTF_8);
        DatasetSchemaView mtxView = svc.resolve(root, "demo/mtx/base/1d", List.of("x"), Map.of());
        assertEquals("invalid", mtxView.status());

        // Invalid JSON Pointer in state.json v2
        Path badPtr = root.resolve("catalog/demo/ptr/base/1d");
        Files.createDirectories(badPtr);
        Files.writeString(badPtr.resolve("schema.json"), """
                {"schema_version": 1, "fields": {"x": {"description": "x", "type": "boolean"}}}
                """, StandardCharsets.UTF_8);
        Files.writeString(badPtr.resolve("state.json"), """
                {"schema_version": 2, "default_state": {"x": false}}
                """, StandardCharsets.UTF_8);
        DatasetSchemaView ptrView = svc.resolve(root, "demo/ptr/base/1d", List.of("x"), Map.of());
        assertEquals("ok", ptrView.status());
        assertTrue(ptrView.defaultState().isEmpty());
        assertFalse(ptrView.warnings().isEmpty());
        assertNull(ptrView.fields().get(0).defaultValue());
    }

    @Test
    void validatesJsonPointerEscaping() {
        assertEquals(List.of("events", "a/b", "c~d"),
                DatasetSchemaService.parseJsonPointer("/events/a~1b/c~0d"));
    }
}
