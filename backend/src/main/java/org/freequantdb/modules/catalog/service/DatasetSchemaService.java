package org.freequantdb.modules.catalog.service;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.modules.catalog.dto.DatasetSchemaDefinition.DatasetSchemaView;
import org.freequantdb.modules.catalog.dto.DatasetSchemaDefinition.FieldDefinition;
import org.freequantdb.modules.catalog.dto.DatasetSchemaDefinition.ResolvedField;
import org.freequantdb.modules.catalog.dto.DatasetSchemaDefinition.SchemaDocument;
import org.freequantdb.modules.catalog.dto.DatasetSchemaDefinition.StateDocument;
import org.freequantdb.modules.catalog.repository.DatasetCompanionRepository;
import org.springframework.stereotype.Service;

/** Reads, validates, and resolves optional schema.json v1 and state.json v1 definitions for any dataset. */
@Service
public class DatasetSchemaService {
    public static final int SCHEMA_VERSION = 1;
    public static final int MAX_DEPTH = 16;
    public static final int MAX_FIELDS = 2000;

    private static final Set<String> ROOT_KEYS = Set.of("schema_version", "groups", "fields");
    private static final Set<String> FIELD_KEYS =
            Set.of("type", "logical_type", "description", "unit", "nullable", "group", "fields", "items");
    private static final Set<String> STATE_KEYS = Set.of("schema_version", "default_state");

    private static final Set<String> PHYSICAL_TYPES = Set.of(
            "string", "boolean",
            "int8", "int16", "int32", "int64",
            "uint8", "uint16", "uint32", "uint64",
            "float32", "float64", "decimal",
            "date32", "date64", "timestamp", "binary",
            "struct", "list", "map");
    private static final Set<String> LOGICAL_JSON_TYPES = Set.of(
            "string", "boolean", "integer", "number", "object", "array");

    private final ObjectMapper strictMapper;
    private final DatasetCompanionRepository repository;
    private final AsyncOperations jobs;

    public DatasetSchemaService(ObjectMapper mapper, DatasetCompanionRepository repository, AsyncOperations jobs) {
        this.strictMapper = mapper.copy()
                .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        this.repository = repository;
        this.jobs = jobs;
    }

    @SdkOperation("catalog.schema")
    public CompletableFuture<Map<String, Object>> schemaOperation(Map<String, Object> args) {
        return jobs.submit(() -> {
            Path root = Path.of((String) args.get("root")).toAbsolutePath().normalize();
            String scope = (String) args.get("scope");
            @SuppressWarnings("unchecked")
            List<String> declaredFields = args.get("fields") instanceof List<?> list
                    ? list.stream().map(String::valueOf).toList()
                    : List.of();
            @SuppressWarnings("unchecked")
            Map<String, String> physicalTypes = args.get("physical_types") instanceof Map<?, ?> map
                    ? toStringMap(map)
                    : Map.of();
            DatasetSchemaView view = resolve(root, scope, declaredFields, physicalTypes);
            return Map.of("value", view);
        });
    }

    public DatasetSchemaView resolve(
            Path root, String scope, List<String> declaredFields, Map<String, String> physicalTypes) {
        List<String> warnings = new ArrayList<>();
        boolean hasReadme = false;
        try {
            hasReadme = repository.hasReadme(root, scope);
        } catch (IOException | RuntimeException ignored) {
            hasReadme = false;
        }

        StateDocument stateDoc = null;
        try {
            Optional<byte[]> stateBytes = repository.readState(root, scope);
            if (stateBytes.isPresent()) {
                stateDoc = parseState(stateBytes.get());
            }
        } catch (IOException | RuntimeException exc) {
            warnings.add("state.json 无效：" + exc.getMessage());
        }
        Map<String, Boolean> rawDefaults = stateDoc != null ? stateDoc.defaultState() : Map.of();

        Optional<byte[]> schemaBytes;
        try {
            schemaBytes = repository.readSchema(root, scope);
        } catch (IOException | RuntimeException exc) {
            return fallback("invalid", null, "schema.json 读取失败：" + exc.getMessage(),
                    warnings, declaredFields, physicalTypes, rawDefaults, hasReadme);
        }
        if (schemaBytes.isEmpty()) {
            return fallback("missing", null, null,
                    warnings, declaredFields, physicalTypes, rawDefaults, hasReadme);
        }

        final SchemaDocument doc;
        try {
            doc = parseSchema(schemaBytes.get(), declaredFields);
        } catch (UnsupportedVersionException exc) {
            return fallback("unsupported_version", exc.version,
                    "不支持的 schema.json 版本：" + exc.version + "（仅支持版本 " + SCHEMA_VERSION + "）",
                    warnings, declaredFields, physicalTypes, rawDefaults, hasReadme);
        } catch (IOException | RuntimeException exc) {
            return fallback("invalid", null, "schema.json 校验失败：" + exc.getMessage(),
                    warnings, declaredFields, physicalTypes, rawDefaults, hasReadme);
        }

        // Resolve state defaults strictly against the validated schema tree.
        Map<String, Boolean> matchedDefaults = new LinkedHashMap<>();
        Map<String, FieldDefinition> fieldIndex = new LinkedHashMap<>();
        collectFieldPaths("", doc.fields(), fieldIndex);
        Map<String, List<String>> leafIndex = new LinkedHashMap<>();
        for (String path : fieldIndex.keySet()) {
            int dot = path.lastIndexOf('.');
            String leaf = dot >= 0 ? path.substring(dot + 1) : path;
            leafIndex.computeIfAbsent(leaf, ignored -> new ArrayList<>()).add(path);
        }
        for (var entry : rawDefaults.entrySet()) {
            String key = entry.getKey();
            String resolvedPath = null;
            if (fieldIndex.containsKey(key)) {
                resolvedPath = key;
            } else {
                List<String> matches = leafIndex.getOrDefault(key, List.of());
                if (matches.size() == 1) {
                    resolvedPath = matches.get(0);
                } else if (matches.size() > 1) {
                    warnings.add("state.json 状态字段存在歧义（请使用完整路径）：" + key);
                    continue;
                } else {
                    warnings.add("state.json 状态字段在 schema.json 中不存在：" + key);
                    continue;
                }
            }
            FieldDefinition target = fieldIndex.get(resolvedPath);
            if (!"boolean".equals(target.type())) {
                warnings.add("state.json 状态字段类型不是 boolean：" + resolvedPath);
                continue;
            }
            matchedDefaults.put(resolvedPath, entry.getValue());
        }

        boolean hasPhysical = physicalTypes != null && !physicalTypes.isEmpty();
        List<ResolvedField> resolved = new ArrayList<>();
        for (String fieldName : declaredFields) {
            FieldDefinition def = doc.fields().get(fieldName);
            String physical = hasPhysical ? physicalTypes.get(fieldName) : null;
            Boolean verified = null;
            if (hasPhysical && physical != null) {
                verified = physicalTypeMatches(def.type(), physical);
                if (!verified) {
                    warnings.add("字段 " + fieldName + " 物理类型不匹配：schema=" + def.type() + ", parquet=" + physical);
                }
            }
            resolved.add(resolveField(fieldName, fieldName, def, doc.groups(), matchedDefaults, physical, verified));
        }

        return new DatasetSchemaView(
                "ok",
                doc.schemaVersion(),
                null,
                List.copyOf(warnings),
                hasPhysical,
                doc.groups(),
                List.copyOf(declaredFields),
                List.copyOf(resolved),
                Collections.unmodifiableMap(matchedDefaults),
                hasReadme);
    }

    private ResolvedField resolveField(
            String name, String path, FieldDefinition def,
            Map<String, String> groups, Map<String, Boolean> defaults,
            String physicalType, Boolean typeVerified) {
        List<ResolvedField> children = null;
        if (def.fields() != null && !def.fields().isEmpty()) {
            children = new ArrayList<>();
            for (var entry : def.fields().entrySet()) {
                String childPath = path + "." + entry.getKey();
                children.add(resolveField(entry.getKey(), childPath, entry.getValue(), groups, defaults, null, null));
            }
        }
        ResolvedField items = null;
        if (def.items() != null) {
            items = resolveField("[]", path + "[]", def.items(), groups, defaults, null, null);
        }
        String groupLabel = def.group() != null && groups != null ? groups.get(def.group()) : null;
        return new ResolvedField(
                name, path, def.type(), def.logicalType(), def.description(), def.unit(),
                def.nullable(), def.group(), groupLabel, defaults.get(path),
                physicalType, typeVerified, children, items);
    }

    private DatasetSchemaView fallback(
            String status, Integer version, String error, List<String> warnings,
            List<String> declaredFields, Map<String, String> physicalTypes,
            Map<String, Boolean> rawDefaults, boolean hasReadme) {
        boolean hasPhysical = physicalTypes != null && !physicalTypes.isEmpty();
        List<ResolvedField> fields = new ArrayList<>();
        for (String name : declaredFields) {
            String physical = hasPhysical ? physicalTypes.get(name) : null;
            fields.add(new ResolvedField(
                    name, name, physical, null, null, null, null, null, null,
                    rawDefaults.get(name), physical, hasPhysical && physical != null ? Boolean.TRUE : null,
                    null, null));
        }
        return new DatasetSchemaView(
                status, version, error, List.copyOf(warnings), hasPhysical,
                Map.of(), List.copyOf(declaredFields), List.copyOf(fields),
                rawDefaults.isEmpty() ? Map.of() : Collections.unmodifiableMap(rawDefaults),
                hasReadme);
    }

    SchemaDocument parseSchema(byte[] bytes, List<String> declaredFields) throws IOException {
        JsonNode root = strictMapper.readTree(bytes);
        if (root == null || !root.isObject()) {
            throw new IllegalArgumentException("schema.json 必须是 JSON 对象");
        }
        for (var names = root.fieldNames(); names.hasNext(); ) {
            String key = names.next();
            if (!ROOT_KEYS.contains(key)) {
                throw new IllegalArgumentException("不支持的顶层属性：" + key);
            }
        }
        JsonNode versionNode = root.get("schema_version");
        if (versionNode == null || !versionNode.isIntegralNumber()) {
            throw new IllegalArgumentException("缺少有效的整数 schema_version");
        }
        int version = versionNode.intValue();
        if (version != SCHEMA_VERSION) {
            throw new UnsupportedVersionException(version);
        }

        Map<String, String> groups = new LinkedHashMap<>();
        JsonNode groupsNode = root.get("groups");
        if (groupsNode != null) {
            if (!groupsNode.isObject()) {
                throw new IllegalArgumentException("groups 必须是对象");
            }
            for (var it = groupsNode.fields(); it.hasNext(); ) {
                var e = it.next();
                if (e.getKey().isBlank() || !e.getValue().isTextual() || e.getValue().asText().isBlank()) {
                    throw new IllegalArgumentException("groups 的键与显示名必须为非空字符串：" + e.getKey());
                }
                groups.put(e.getKey(), e.getValue().asText());
            }
        }

        JsonNode fieldsNode = root.get("fields");
        if (fieldsNode == null || !fieldsNode.isObject()) {
            throw new IllegalArgumentException("fields 必须是非空对象");
        }
        int[] counter = {0};
        Map<String, FieldDefinition> fields = parseFieldMap(fieldsNode, groups, false, 0, counter);

        if (declaredFields != null && !declaredFields.isEmpty()) {
            Set<String> expected = new LinkedHashSet<>(declaredFields);
            if (!fields.keySet().equals(expected)) {
                throw new IllegalArgumentException("顶层 fields 集合与 index.json.fields 不一致");
            }
        }
        return new SchemaDocument(version, Collections.unmodifiableMap(groups), Collections.unmodifiableMap(fields));
    }

    private Map<String, FieldDefinition> parseFieldMap(
            JsonNode node, Map<String, String> groups, boolean nestedJson, int depth, int[] counter) {
        if (depth > MAX_DEPTH) {
            throw new IllegalArgumentException("字段嵌套深度超过上限 " + MAX_DEPTH);
        }
        Map<String, FieldDefinition> result = new LinkedHashMap<>();
        for (var it = node.fields(); it.hasNext(); ) {
            var entry = it.next();
            String name = entry.getKey();
            if (name.isBlank()) {
                throw new IllegalArgumentException("字段名不能为空");
            }
            if (++counter[0] > MAX_FIELDS) {
                throw new IllegalArgumentException("字段总数超过上限 " + MAX_FIELDS);
            }
            result.put(name, parseField(name, entry.getValue(), groups, nestedJson, depth, counter));
        }
        return Collections.unmodifiableMap(result);
    }

    private FieldDefinition parseField(
            String name, JsonNode node, Map<String, String> groups,
            boolean nestedJson, int depth, int[] counter) {
        if (!node.isObject()) {
            throw new IllegalArgumentException("字段定义必须是对象：" + name);
        }
        for (var names = node.fieldNames(); names.hasNext(); ) {
            String key = names.next();
            if (!FIELD_KEYS.contains(key)) {
                throw new IllegalArgumentException("字段 " + name + " 存在不支持的属性：" + key);
            }
        }
        JsonNode typeNode = node.get("type");
        if (typeNode == null || !typeNode.isTextual() || typeNode.asText().isBlank()) {
            throw new IllegalArgumentException("字段 " + name + " 缺少有效 type");
        }
        String type = typeNode.asText();
        boolean validType = nestedJson
                ? (LOGICAL_JSON_TYPES.contains(type) || PHYSICAL_TYPES.contains(type))
                : PHYSICAL_TYPES.contains(type);
        if (!validType) {
            throw new IllegalArgumentException("字段 " + name + " 类型不合法：" + type);
        }

        String logicalType = optionalText(node, "logical_type", name);
        String description = optionalText(node, "description", name);
        String unit = optionalText(node, "unit", name);
        Boolean nullable = null;
        if (node.has("nullable")) {
            JsonNode n = node.get("nullable");
            if (!n.isBoolean()) throw new IllegalArgumentException("字段 " + name + " 的 nullable 必须是布尔值");
            nullable = n.booleanValue();
        }
        String group = optionalText(node, "group", name);
        if (group != null && !groups.containsKey(group)) {
            throw new IllegalArgumentException("字段 " + name + " 引用了未定义的分组：" + group);
        }

        boolean isJsonContainer = "json".equals(logicalType) && "string".equals(type);
        boolean isObjectContainer = "struct".equals(type) || "object".equals(type) || isJsonContainer;
        boolean isArrayContainer = "list".equals(type) || "array".equals(type);

        Map<String, FieldDefinition> children = null;
        if (node.has("fields")) {
            if (!isObjectContainer) {
                throw new IllegalArgumentException("字段 " + name + " 类型为 " + type + "，不允许声明子 fields");
            }
            JsonNode childNode = node.get("fields");
            if (!childNode.isObject()) {
                throw new IllegalArgumentException("字段 " + name + " 的 fields 必须是对象");
            }
            children = parseFieldMap(childNode, groups, nestedJson || isJsonContainer || "object".equals(type),
                    depth + 1, counter);
        }

        FieldDefinition items = null;
        if (node.has("items")) {
            if (!isArrayContainer) {
                throw new IllegalArgumentException("字段 " + name + " 类型为 " + type + "，不允许声明 items");
            }
            if (++counter[0] > MAX_FIELDS) {
                throw new IllegalArgumentException("字段总数超过上限 " + MAX_FIELDS);
            }
            items = parseField(name + "[]", node.get("items"), groups, nestedJson, depth + 1, counter);
        }

        return new FieldDefinition(type, logicalType, description, unit, nullable, group, children, items);
    }

    StateDocument parseState(byte[] bytes) throws IOException {
        JsonNode root = strictMapper.readTree(bytes);
        if (root == null || !root.isObject()) {
            throw new IllegalArgumentException("state.json 必须是 JSON 对象");
        }
        for (var names = root.fieldNames(); names.hasNext(); ) {
            String key = names.next();
            if (!STATE_KEYS.contains(key)) {
                throw new IllegalArgumentException("不支持的属性：" + key);
            }
        }
        JsonNode versionNode = root.get("schema_version");
        if (versionNode == null || !versionNode.isIntegralNumber() || versionNode.intValue() != SCHEMA_VERSION) {
            throw new IllegalArgumentException("不支持的 state.json 版本");
        }
        JsonNode defaultsNode = root.get("default_state");
        if (defaultsNode == null || !defaultsNode.isObject() || defaultsNode.isEmpty()) {
            throw new IllegalArgumentException("default_state 必须是非空对象");
        }
        Map<String, Boolean> defaults = new LinkedHashMap<>();
        for (var it = defaultsNode.fields(); it.hasNext(); ) {
            var e = it.next();
            if (e.getKey().isBlank() || !e.getValue().isBoolean()) {
                throw new IllegalArgumentException("default_state 值必须为布尔值：" + e.getKey());
            }
            defaults.put(e.getKey(), e.getValue().booleanValue());
        }
        return new StateDocument(SCHEMA_VERSION, Collections.unmodifiableMap(defaults));
    }

    private static String optionalText(JsonNode node, String key, String fieldName) {
        if (!node.has(key)) return null;
        JsonNode value = node.get(key);
        if (!value.isTextual()) {
            throw new IllegalArgumentException("字段 " + fieldName + " 的 " + key + " 必须是字符串");
        }
        String text = value.asText();
        return text.isEmpty() ? null : text;
    }

    private static void collectFieldPaths(
            String prefix, Map<String, FieldDefinition> fields, Map<String, FieldDefinition> out) {
        if (fields == null) return;
        for (var e : fields.entrySet()) {
            String path = prefix.isEmpty() ? e.getKey() : prefix + "." + e.getKey();
            out.put(path, e.getValue());
            collectFieldPaths(path, e.getValue().fields(), out);
        }
    }

    static boolean physicalTypeMatches(String declaredType, String physicalType) {
        String p = physicalType.toLowerCase(Locale.ROOT);
        return switch (declaredType) {
            case "string" -> p.equals("string") || p.equals("utf8") || p.startsWith("large_utf8") || p.startsWith("binary");
            case "boolean" -> p.equals("bool") || p.equals("boolean");
            case "int8", "int16", "int32", "int64" -> p.equals(declaredType);
            case "uint8", "uint16", "uint32", "uint64" -> p.equals(declaredType);
            case "float32" -> p.equals("float32") || p.equals("float");
            case "float64" -> p.equals("float64") || p.equals("double");
            case "decimal" -> p.startsWith("decimal");
            case "date32", "date64" -> p.equals(declaredType) || p.startsWith("date");
            case "timestamp" -> p.startsWith("timestamp");
            case "binary" -> p.contains("binary");
            case "struct" -> p.startsWith("struct");
            case "list" -> p.startsWith("list");
            case "map" -> p.startsWith("map");
            default -> false;
        };
    }

    private static Map<String, String> toStringMap(Map<?, ?> raw) {
        Map<String, String> out = new LinkedHashMap<>();
        for (var e : raw.entrySet()) {
            if (e.getKey() instanceof String k && e.getValue() instanceof String v) {
                out.put(k, v);
            }
        }
        return out;
    }

    private static final class UnsupportedVersionException extends RuntimeException {
        final int version;

        UnsupportedVersionException(int version) {
            super("Unsupported schema version: " + version);
            this.version = version;
        }
    }
}
