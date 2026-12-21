package org.freequantdb.modules.catalog.service;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Path;
import java.time.DateTimeException;
import java.time.LocalDate;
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
import java.util.regex.Pattern;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.modules.catalog.dto.DatasetSchemaDefinition.DatasetSchemaView;
import org.freequantdb.modules.catalog.dto.DatasetSchemaDefinition.FieldDefinition;
import org.freequantdb.modules.catalog.dto.DatasetSchemaDefinition.GroupSpec;
import org.freequantdb.modules.catalog.dto.DatasetSchemaDefinition.ResolvedField;
import org.freequantdb.modules.catalog.dto.DatasetSchemaDefinition.SchemaDocument;
import org.freequantdb.modules.catalog.dto.DatasetSchemaDefinition.StateDocument;
import org.freequantdb.modules.catalog.repository.DatasetCompanionRepository;
import org.springframework.stereotype.Service;

/**
 * Reads, validates, and resolves optional schema.json v1 (recursive groups & fields)
 * and state.json v2 (RFC 6901 JSON Pointer boolean defaults) for any dataset.
 */
@Service
public class DatasetSchemaService {
    public static final int SCHEMA_VERSION = 1;
    public static final int STATE_VERSION = 2;
    public static final int MAX_DEPTH = 16;
    public static final int MAX_FIELDS = 2000;

    private static final Pattern GROUP_SEGMENT = Pattern.compile("[a-z0-9][a-z0-9_-]{0,63}");
    private static final Set<String> ROOT_KEYS = Set.of("schema_version", "groups", "fields");
    private static final Set<String> GROUP_KEYS = Set.of("label", "description", "groups");
    private static final Set<String> FIELD_KEYS = Set.of(
            "label", "description", "type", "logical_type", "unit", "nullable", "required",
            "group", "fields", "items", "keys", "values",
            "precision", "scale", "time_unit", "timezone", "enum");
    private static final Set<String> STATE_KEYS = Set.of("schema_version", "baseline_date", "default_state");
    private static final Set<String> TIME_UNITS = Set.of("s", "ms", "us", "ns");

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
            List<String> declaredFields = args.get("fields") instanceof List<?> list
                    ? list.stream().map(String::valueOf).toList()
                    : List.of();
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
                stateDoc = parseState(stateBytes.get(), declaredFields);
            }
        } catch (IOException | RuntimeException exc) {
            warnings.add("state.json 无效：" + exc.getMessage());
        }
        Integer stateVersion = stateDoc != null ? stateDoc.schemaVersion() : null;
        String baselineDate = stateDoc != null ? stateDoc.baselineDate() : null;
        Map<String, Boolean> rawDefaults = stateDoc != null ? stateDoc.defaultState() : Map.of();

        Optional<byte[]> schemaBytes;
        try {
            schemaBytes = repository.readSchema(root, scope);
        } catch (IOException | RuntimeException exc) {
            return fallback("invalid", null, "schema.json 读取失败：" + exc.getMessage(),
                    warnings, declaredFields, physicalTypes, stateVersion, baselineDate, rawDefaults, hasReadme);
        }
        if (schemaBytes.isEmpty()) {
            return fallback("missing", null, null,
                    warnings, declaredFields, physicalTypes, stateVersion, baselineDate, rawDefaults, hasReadme);
        }

        final SchemaDocument doc;
        try {
            doc = parseSchema(schemaBytes.get(), declaredFields);
        } catch (UnsupportedVersionException exc) {
            return fallback("unsupported_version", exc.version,
                    "不支持的 schema.json 版本：" + exc.version + "（仅支持版本 " + SCHEMA_VERSION + "）",
                    warnings, declaredFields, physicalTypes, stateVersion, baselineDate, rawDefaults, hasReadme);
        } catch (IOException | RuntimeException exc) {
            return fallback("invalid", null, "schema.json 校验失败：" + exc.getMessage(),
                    warnings, declaredFields, physicalTypes, stateVersion, baselineDate, rawDefaults, hasReadme);
        }

        Map<String, String> groupLabels = new LinkedHashMap<>();
        flattenGroupLabels("", doc.groups(), groupLabels);

        // Index fields by RFC 6901 JSON Pointer for strict state.json v2 matching.
        Map<String, FieldDefinition> pointerIndex = new LinkedHashMap<>();
        collectFieldPointers("", doc.fields(), pointerIndex);

        Map<String, Boolean> matchedDefaults = new LinkedHashMap<>();
        for (var entry : rawDefaults.entrySet()) {
            String pointer = entry.getKey();
            FieldDefinition target = pointerIndex.get(pointer);
            if (target == null) {
                warnings.add("state.json 状态指针在 schema.json 中不存在：" + pointer);
                continue;
            }
            if (target.type() != null && !"boolean".equals(target.type()) && !"bool".equals(target.type())) {
                warnings.add("state.json 状态指针类型不是 boolean：" + pointer);
                continue;
            }
            matchedDefaults.put(pointer, entry.getValue());
        }

        boolean hasPhysical = physicalTypes != null && !physicalTypes.isEmpty();
        List<ResolvedField> resolved = new ArrayList<>();
        for (String fieldName : declaredFields) {
            FieldDefinition def = doc.fields().get(fieldName);
            String physical = hasPhysical ? physicalTypes.get(fieldName) : null;
            Boolean verified = null;
            if (hasPhysical && physical != null && def.type() != null) {
                verified = physicalTypeMatches(def.type(), physical);
                if (!verified) {
                    warnings.add("字段 " + fieldName + " 物理类型不匹配：schema=" + def.type() + ", parquet=" + physical);
                }
            }
            String ptr = "/" + escapePointerToken(fieldName);
            resolved.add(resolveField(fieldName, ptr, def, groupLabels, matchedDefaults, physical, verified));
        }

        return new DatasetSchemaView(
                "ok",
                doc.schemaVersion(),
                null,
                List.copyOf(warnings),
                hasPhysical,
                doc.groups(),
                Collections.unmodifiableMap(groupLabels),
                List.copyOf(declaredFields),
                List.copyOf(resolved),
                stateVersion,
                baselineDate,
                Collections.unmodifiableMap(matchedDefaults),
                hasReadme);
    }

    private ResolvedField resolveField(
            String name, String pointer, FieldDefinition def,
            Map<String, String> groupLabels, Map<String, Boolean> defaults,
            String physicalType, Boolean typeVerified) {
        List<ResolvedField> children = null;
        if (def.fields() != null && !def.fields().isEmpty()) {
            children = new ArrayList<>();
            for (var entry : def.fields().entrySet()) {
                String childPtr = pointer + "/" + escapePointerToken(entry.getKey());
                children.add(resolveField(entry.getKey(), childPtr, entry.getValue(), groupLabels, defaults, null, null));
            }
        }
        ResolvedField items = def.items() == null ? null
                : resolveField("[]", pointer + "/*", def.items(), groupLabels, defaults, null, null);
        ResolvedField keys = def.keys() == null ? null
                : resolveField("key", pointer + ".key", def.keys(), groupLabels, defaults, null, null);
        ResolvedField values = def.values() == null ? null
                : resolveField("value", pointer + ".value", def.values(), groupLabels, defaults, null, null);
        String groupLabel = def.group() != null ? groupLabels.get(def.group()) : null;
        return new ResolvedField(
                name, pointer, def.label(), def.type(), def.logicalType(), def.description(),
                def.unit(), def.nullable(), def.required(), def.group(), groupLabel,
                defaults.get(pointer), physicalType, typeVerified,
                def.precision(), def.scale(), def.timeUnit(), def.timezone(), def.enumValues(),
                children, items, keys, values);
    }

    private DatasetSchemaView fallback(
            String status, Integer version, String error, List<String> warnings,
            List<String> declaredFields, Map<String, String> physicalTypes,
            Integer stateVersion, String baselineDate, Map<String, Boolean> rawDefaults,
            boolean hasReadme) {
        boolean hasPhysical = physicalTypes != null && !physicalTypes.isEmpty();
        List<ResolvedField> fields = new ArrayList<>();
        for (String name : declaredFields) {
            String physical = hasPhysical ? physicalTypes.get(name) : null;
            String ptr = "/" + escapePointerToken(name);
            fields.add(new ResolvedField(
                    name, ptr, null, physical, null, null, null, null, null, null, null,
                    rawDefaults.get(ptr), physical, hasPhysical && physical != null ? Boolean.TRUE : null,
                    null, null, null, null, null, null, null, null, null));
        }
        return new DatasetSchemaView(
                status, version, error, List.copyOf(warnings), hasPhysical,
                Map.of(), Map.of(), List.copyOf(declaredFields), List.copyOf(fields),
                stateVersion, baselineDate,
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

        Map<String, GroupSpec> groups = Map.of();
        Map<String, String> flatGroups = new LinkedHashMap<>();
        if (root.has("groups")) {
            JsonNode groupsNode = root.get("groups");
            if (!groupsNode.isObject()) {
                throw new IllegalArgumentException("groups 必须是对象");
            }
            groups = parseGroups(groupsNode, "", 0);
            flattenGroupLabels("", groups, flatGroups);
        }

        JsonNode fieldsNode = root.get("fields");
        if (fieldsNode == null || !fieldsNode.isObject()) {
            throw new IllegalArgumentException("fields 必须是非空对象");
        }
        int[] counter = {0};
        Map<String, FieldDefinition> fields = parseFieldMap(fieldsNode, flatGroups, 0, counter);

        if (declaredFields != null && !declaredFields.isEmpty()) {
            Set<String> expected = new LinkedHashSet<>(declaredFields);
            if (!fields.keySet().equals(expected)) {
                throw new IllegalArgumentException("顶层 fields 集合与 index.json.fields 不一致");
            }
        }
        return new SchemaDocument(version, groups, Collections.unmodifiableMap(fields));
    }

    private Map<String, GroupSpec> parseGroups(JsonNode node, String prefix, int depth) {
        if (depth > MAX_DEPTH) {
            throw new IllegalArgumentException("分组嵌套深度超过上限 " + MAX_DEPTH);
        }
        Map<String, GroupSpec> result = new LinkedHashMap<>();
        for (var it = node.fields(); it.hasNext(); ) {
            var e = it.next();
            String key = e.getKey();
            if (!GROUP_SEGMENT.matcher(key).matches()) {
                throw new IllegalArgumentException("非法分组标识：" + key);
            }
            JsonNode val = e.getValue();
            if (!val.isObject()) {
                throw new IllegalArgumentException("分组定义必须是对象：" + key);
            }
            for (var names = val.fieldNames(); names.hasNext(); ) {
                String attr = names.next();
                if (!GROUP_KEYS.contains(attr)) {
                    throw new IllegalArgumentException("分组 " + key + " 包含不支持的属性：" + attr);
                }
            }
            JsonNode labelNode = val.get("label");
            if (labelNode == null || !labelNode.isTextual() || labelNode.asText().isBlank()) {
                throw new IllegalArgumentException("分组 " + key + " 缺少非空 label");
            }
            String description = optionalNonBlankText(val, "description", key);
            Map<String, GroupSpec> children = null;
            if (val.has("groups")) {
                JsonNode sub = val.get("groups");
                if (!sub.isObject()) {
                    throw new IllegalArgumentException("分组 " + key + " 的 groups 必须是对象");
                }
                String nextPrefix = prefix.isEmpty() ? key : prefix + "." + key;
                children = parseGroups(sub, nextPrefix, depth + 1);
            }
            result.put(key, new GroupSpec(labelNode.asText(), description, children));
        }
        return Collections.unmodifiableMap(result);
    }

    private static void flattenGroupLabels(String prefix, Map<String, GroupSpec> groups, Map<String, String> out) {
        if (groups == null) return;
        for (var e : groups.entrySet()) {
            String path = prefix.isEmpty() ? e.getKey() : prefix + "." + e.getKey();
            out.put(path, e.getValue().label());
            flattenGroupLabels(path, e.getValue().groups(), out);
        }
    }

    private Map<String, FieldDefinition> parseFieldMap(
            JsonNode node, Map<String, String> flatGroups, int depth, int[] counter) {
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
            result.put(name, parseField(name, entry.getValue(), flatGroups, depth, counter));
        }
        return Collections.unmodifiableMap(result);
    }

    private FieldDefinition parseField(
            String name, JsonNode node, Map<String, String> flatGroups, int depth, int[] counter) {
        if (!node.isObject()) {
            throw new IllegalArgumentException("字段定义必须是对象：" + name);
        }
        for (var names = node.fieldNames(); names.hasNext(); ) {
            String key = names.next();
            if (!FIELD_KEYS.contains(key)) {
                throw new IllegalArgumentException("字段 " + name + " 存在不支持的属性：" + key);
            }
        }
        String label = optionalNonBlankText(node, "label", name);
        JsonNode descNode = node.get("description");
        if (descNode == null || !descNode.isTextual() || descNode.asText().isBlank()) {
            throw new IllegalArgumentException("字段 " + name + " 缺少非空 description");
        }
        String description = descNode.asText();
        String type = optionalNonBlankText(node, "type", name);
        String logicalType = optionalNonBlankText(node, "logical_type", name);
        String unit = optionalNonBlankText(node, "unit", name);
        Boolean nullable = optionalBoolean(node, "nullable", name);
        Boolean required = optionalBoolean(node, "required", name);
        String group = optionalNonBlankText(node, "group", name);
        if (group != null && !flatGroups.containsKey(group)) {
            throw new IllegalArgumentException("字段 " + name + " 引用了未定义的分组路径：" + group);
        }

        boolean hasFields = node.has("fields");
        boolean hasItems = node.has("items");
        boolean hasKeys = node.has("keys");
        boolean hasValues = node.has("values");
        if (hasKeys != hasValues) {
            throw new IllegalArgumentException("字段 " + name + " 的 keys 与 values 必须成对出现");
        }
        int kindCount = (hasFields ? 1 : 0) + (hasItems ? 1 : 0) + (hasKeys ? 1 : 0);
        if (kindCount > 1) {
            throw new IllegalArgumentException("字段 " + name + " 的 fields、items、keys/values 互斥");
        }

        Map<String, FieldDefinition> children = null;
        if (hasFields) {
            JsonNode childNode = node.get("fields");
            if (!childNode.isObject()) {
                throw new IllegalArgumentException("字段 " + name + " 的 fields 必须是对象");
            }
            children = parseFieldMap(childNode, flatGroups, depth + 1, counter);
        }
        FieldDefinition items = null;
        if (hasItems) {
            if (++counter[0] > MAX_FIELDS) {
                throw new IllegalArgumentException("字段总数超过上限 " + MAX_FIELDS);
            }
            items = parseField(name + "[]", node.get("items"), flatGroups, depth + 1, counter);
        }
        FieldDefinition keys = null;
        FieldDefinition values = null;
        if (hasKeys) {
            if ((counter[0] += 2) > MAX_FIELDS) {
                throw new IllegalArgumentException("字段总数超过上限 " + MAX_FIELDS);
            }
            keys = parseField(name + ".key", node.get("keys"), flatGroups, depth + 1, counter);
            values = parseField(name + ".value", node.get("values"), flatGroups, depth + 1, counter);
        }

        Integer precision = null;
        if (node.has("precision")) {
            JsonNode p = node.get("precision");
            if (!p.isIntegralNumber() || p.intValue() <= 0) {
                throw new IllegalArgumentException("字段 " + name + " 的 precision 必须是正整数");
            }
            precision = p.intValue();
        }
        Integer scale = null;
        if (node.has("scale")) {
            JsonNode s = node.get("scale");
            if (!s.isIntegralNumber()) {
                throw new IllegalArgumentException("字段 " + name + " 的 scale 必须是整数");
            }
            scale = s.intValue();
        }
        String timeUnit = optionalNonBlankText(node, "time_unit", name);
        if (timeUnit != null && !TIME_UNITS.contains(timeUnit)) {
            throw new IllegalArgumentException("字段 " + name + " 的 time_unit 必须是 s/ms/us/ns");
        }
        String timezone = optionalNonBlankText(node, "timezone", name);
        List<Object> enumValues = null;
        if (node.has("enum")) {
            JsonNode eNode = node.get("enum");
            if (!eNode.isArray() || eNode.isEmpty()) {
                throw new IllegalArgumentException("字段 " + name + " 的 enum 必须是非空数组");
            }
            Set<String> seen = new LinkedHashSet<>();
            List<Object> list = new ArrayList<>();
            for (JsonNode item : eNode) {
                Object v = strictMapper.convertValue(item, Object.class);
                if (!seen.add(item.toString())) {
                    throw new IllegalArgumentException("字段 " + name + " 的 enum 包含重复值");
                }
                list.add(v);
            }
            enumValues = Collections.unmodifiableList(list);
        }

        return new FieldDefinition(
                label, description, type, logicalType, unit, nullable, required, group,
                children, items, keys, values, precision, scale, timeUnit, timezone, enumValues);
    }

    StateDocument parseState(byte[] bytes, List<String> declaredFields) throws IOException {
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
        if (versionNode == null || !versionNode.isIntegralNumber() || versionNode.intValue() != STATE_VERSION) {
            throw new IllegalArgumentException("不支持的 state.json 版本（预期 schema_version=" + STATE_VERSION + "）");
        }
        String baselineDate = null;
        if (root.has("baseline_date")) {
            JsonNode b = root.get("baseline_date");
            if (!b.isTextual()) {
                throw new IllegalArgumentException("baseline_date 必须是 ISO 日期字符串");
            }
            try {
                LocalDate.parse(b.asText());
            } catch (DateTimeException e) {
                throw new IllegalArgumentException("baseline_date 不是合法 ISO 日期：" + b.asText());
            }
            baselineDate = b.asText();
        }
        JsonNode defaultsNode = root.get("default_state");
        if (defaultsNode == null || !defaultsNode.isObject() || defaultsNode.isEmpty()) {
            throw new IllegalArgumentException("default_state 必须是非空对象");
        }
        Set<String> validRoots = declaredFields == null || declaredFields.isEmpty()
                ? null : new LinkedHashSet<>(declaredFields);
        Map<String, Boolean> defaults = new LinkedHashMap<>();
        for (var it = defaultsNode.fields(); it.hasNext(); ) {
            var e = it.next();
            String pointer = e.getKey();
            List<String> tokens = parseJsonPointer(pointer);
            if (validRoots != null && !validRoots.contains(tokens.get(0))) {
                throw new IllegalArgumentException("default_state 根字段不在 index.fields 中：" + pointer);
            }
            if (!e.getValue().isBoolean()) {
                throw new IllegalArgumentException("default_state 值必须为布尔值：" + pointer);
            }
            defaults.put(pointer, e.getValue().booleanValue());
        }
        return new StateDocument(STATE_VERSION, baselineDate, Collections.unmodifiableMap(defaults));
    }

    /** Parse RFC 6901 JSON Pointer into unescaped tokens. Rejects empty or non-slash-prefixed strings. */
    public static List<String> parseJsonPointer(String pointer) {
        if (pointer == null || !pointer.startsWith("/") || pointer.equals("/")) {
            throw new IllegalArgumentException("default_state 键必须是有效的 RFC 6901 JSON Pointer：" + pointer);
        }
        String[] raw = pointer.substring(1).split("/", -1);
        List<String> tokens = new ArrayList<>(raw.length);
        for (String part : raw) {
            if (part.isEmpty()) {
                throw new IllegalArgumentException("JSON Pointer 不允许空路径段：" + pointer);
            }
            // Validate escape sequences (~0 or ~1 only)
            for (int i = 0; i < part.length(); i++) {
                if (part.charAt(i) == '~') {
                    if (i + 1 >= part.length() || (part.charAt(i + 1) != '0' && part.charAt(i + 1) != '1')) {
                        throw new IllegalArgumentException("JSON Pointer 存在非法转义：" + pointer);
                    }
                    i++;
                }
            }
            tokens.add(part.replace("~1", "/").replace("~0", "~"));
        }
        return tokens;
    }

    public static String escapePointerToken(String token) {
        return token.replace("~", "~0").replace("/", "~1");
    }

    private static String optionalNonBlankText(JsonNode node, String key, String fieldName) {
        if (!node.has(key)) return null;
        JsonNode value = node.get(key);
        if (!value.isTextual() || value.asText().isBlank()) {
            throw new IllegalArgumentException("字段 " + fieldName + " 的 " + key + " 必须是非空字符串");
        }
        return value.asText();
    }

    private static Boolean optionalBoolean(JsonNode node, String key, String fieldName) {
        if (!node.has(key)) return null;
        JsonNode n = node.get(key);
        if (!n.isBoolean()) {
            throw new IllegalArgumentException("字段 " + fieldName + " 的 " + key + " 必须是布尔值");
        }
        return n.booleanValue();
    }

    private static void collectFieldPointers(
            String prefix, Map<String, FieldDefinition> fields, Map<String, FieldDefinition> out) {
        if (fields == null) return;
        for (var e : fields.entrySet()) {
            String ptr = prefix + "/" + escapePointerToken(e.getKey());
            out.put(ptr, e.getValue());
            collectFieldPointers(ptr, e.getValue().fields(), out);
        }
    }

    static boolean physicalTypeMatches(String declaredType, String physicalType) {
        String p = physicalType.toLowerCase(Locale.ROOT);
        return switch (declaredType) {
            case "string" -> p.equals("string") || p.equals("utf8") || p.startsWith("large_utf8") || p.startsWith("binary");
            case "bool", "boolean" -> p.equals("bool") || p.equals("boolean");
            case "int8", "int16", "int32", "int64" -> p.equals(declaredType);
            case "uint8", "uint16", "uint32", "uint64" -> p.equals(declaredType);
            case "float32" -> p.equals("float32") || p.equals("float");
            case "float64" -> p.equals("float64") || p.equals("double");
            case "decimal" -> p.startsWith("decimal");
            case "date", "date32", "date64" -> p.equals(declaredType) || p.startsWith("date");
            case "timestamp" -> p.startsWith("timestamp");
            case "time" -> p.startsWith("time");
            case "duration" -> p.startsWith("duration");
            case "binary" -> p.contains("binary");
            case "struct" -> p.startsWith("struct");
            case "list" -> p.startsWith("list");
            case "map" -> p.startsWith("map");
            default -> true;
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
