package org.freequantdb.modules.catalog.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;
import java.util.Map;

/** Strongly typed recursive dataset field definition models for schema.json v1 and state.json v2. */
public final class DatasetSchemaDefinition {
    private DatasetSchemaDefinition() {}

    public record SchemaDocument(
            @JsonProperty("schema_version") int schemaVersion,
            Map<String, GroupSpec> groups,
            Map<String, FieldDefinition> fields) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record GroupSpec(
            String label,
            String description,
            Map<String, GroupSpec> groups) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record FieldDefinition(
            String label,
            String description,
            String type,
            @JsonProperty("logical_type") String logicalType,
            String unit,
            Boolean nullable,
            Boolean required,
            String group,
            Map<String, FieldDefinition> fields,
            FieldDefinition items,
            FieldDefinition keys,
            FieldDefinition values,
            Integer precision,
            Integer scale,
            @JsonProperty("time_unit") String timeUnit,
            String timezone,
            @JsonProperty("enum") List<Object> enumValues) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record StateDocument(
            @JsonProperty("schema_version") int schemaVersion,
            @JsonProperty("baseline_date") String baselineDate,
            @JsonProperty("default_state") Map<String, Boolean> defaultState) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ResolvedField(
            String name,
            String path,
            String label,
            String type,
            @JsonProperty("logical_type") String logicalType,
            String description,
            String unit,
            Boolean nullable,
            Boolean required,
            String group,
            @JsonProperty("group_label") String groupLabel,
            @JsonProperty("default_value") Boolean defaultValue,
            @JsonProperty("physical_type") String physicalType,
            @JsonProperty("type_verified") Boolean typeVerified,
            Integer precision,
            Integer scale,
            @JsonProperty("time_unit") String timeUnit,
            String timezone,
            @JsonProperty("enum") List<Object> enumValues,
            List<ResolvedField> fields,
            ResolvedField items,
            ResolvedField keys,
            ResolvedField values) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record DatasetSchemaView(
            String status,
            @JsonProperty("schema_version") Integer schemaVersion,
            String error,
            List<String> warnings,
            @JsonProperty("physical_verified") boolean physicalVerified,
            Map<String, GroupSpec> groups,
            @JsonProperty("group_labels") Map<String, String> groupLabels,
            @JsonProperty("field_order") List<String> fieldOrder,
            List<ResolvedField> fields,
            @JsonProperty("state_version") Integer stateVersion,
            @JsonProperty("baseline_date") String baselineDate,
            @JsonProperty("default_state") Map<String, Boolean> defaultState,
            @JsonProperty("has_readme") boolean hasReadme) {}
}
