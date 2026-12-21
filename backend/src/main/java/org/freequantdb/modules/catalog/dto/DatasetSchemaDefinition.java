package org.freequantdb.modules.catalog.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;
import java.util.Map;

/** Strongly typed recursive dataset field definition models for schema.json v1 and state.json v1. */
public final class DatasetSchemaDefinition {
    private DatasetSchemaDefinition() {}

    public record SchemaDocument(
            @JsonProperty("schema_version") int schemaVersion,
            Map<String, String> groups,
            Map<String, FieldDefinition> fields) {}

    public record FieldDefinition(
            String type,
            @JsonProperty("logical_type") String logicalType,
            String description,
            String unit,
            Boolean nullable,
            String group,
            Map<String, FieldDefinition> fields,
            FieldDefinition items) {}

    public record StateDocument(
            @JsonProperty("schema_version") int schemaVersion,
            @JsonProperty("default_state") Map<String, Boolean> defaultState) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ResolvedField(
            String name,
            String path,
            String type,
            @JsonProperty("logical_type") String logicalType,
            String description,
            String unit,
            Boolean nullable,
            String group,
            @JsonProperty("group_label") String groupLabel,
            @JsonProperty("default_value") Boolean defaultValue,
            @JsonProperty("physical_type") String physicalType,
            @JsonProperty("type_verified") Boolean typeVerified,
            List<ResolvedField> fields,
            ResolvedField items) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record DatasetSchemaView(
            String status,
            @JsonProperty("schema_version") Integer schemaVersion,
            String error,
            List<String> warnings,
            @JsonProperty("physical_verified") boolean physicalVerified,
            Map<String, String> groups,
            @JsonProperty("field_order") List<String> fieldOrder,
            List<ResolvedField> fields,
            @JsonProperty("default_state") Map<String, Boolean> defaultState,
            @JsonProperty("has_readme") boolean hasReadme) {}
}
