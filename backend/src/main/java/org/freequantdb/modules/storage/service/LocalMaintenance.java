package org.freequantdb.modules.storage.service;

import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.download.service.DownloadManagement;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;

import org.springframework.stereotype.Service;

/** Plan authorized local deletions from current filesystem and transfer evidence. */
@Service
public class LocalMaintenance implements ManagementDomain {
    private static final Pattern ID = Pattern.compile("[a-f0-9]{64}");
    private final ObjectMapper mapper;

    public LocalMaintenance(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public Set<String> operations() {
        return Set.of("local.preview", "local.select", "local.check_busy", "local.validate_ids", "repair.authorize");
    }

    @Override
    public Object handle(String operation, Map<String, Object> args) {
        return switch (operation) {
            case "local.preview" -> preview(args);
            case "local.select" -> select(args);
            case "local.check_busy" -> checkBusy(args);
            case "local.validate_ids" -> validateIds(args.get("ids"));
            case "repair.authorize" -> authorizeRepair(args);
            default -> throw new IllegalArgumentException("Unknown local maintenance operation");
        };
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> rows(Map<String, Object> args) {
        return (List<Map<String, Object>>) args.get("rows");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, List<Object>> stamps(Object value) {
        return (Map<String, List<Object>>) value;
    }

    private List<Map<String, Object>> preview(Map<String, Object> args) {
        List<Map<String, Object>> result = new ArrayList<>();
        for (Map<String, Object> row : rows(args)) {
            Map<String, List<Object>> data = stamps(row.get("data"));
            Map<String, List<Object>> uniquePaths = new HashMap<>(data);
            uniquePaths.putAll(stamps(row.get("staging")));
            Map<List<Object>, Long> objects = new HashMap<>();
            uniquePaths.forEach((path, stamp) -> {
                Object inode = stamp.get(1);
                if (inode == null || (inode instanceof Number number && number.longValue() == 0)) inode = path;
                objects.put(List.of(stamp.get(0), inode), ((Number) stamp.get(2)).longValue());
            });
            List<List<Object>> sorted = new ArrayList<>();
            new TreeMap<>(data).forEach((path, stamp) -> sorted.add(List.of(path, stamp)));
            @SuppressWarnings("unchecked")
            Map<String, Object> item = new LinkedHashMap<>((Map<String, Object>) row.get("description"));
            item.put("id", fingerprint(List.of(row.get("key"), row.get("identities"), sorted)));
            item.put("size_bytes", objects.values().stream().mapToLong(Long::longValue).sum());
            result.add(Map.of("path", row.get("path"), "item", item));
        }
        result.sort(Comparator.comparing(LocalMaintenance::period).reversed());
        return result;
    }

    private static String period(Map<String, Object> plan) {
        return (String) ((Map<?, ?>) plan.get("item")).get("period");
    }

    private String fingerprint(List<Object> evidence) {
        try {
            var sha = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(sha.digest(mapper.writeValueAsBytes(evidence)));
        } catch (NoSuchAlgorithmException | JsonProcessingException error) {
            throw new IllegalStateException("Cannot generate local selection identity", error);
        }
    }

    private static List<?> validateIds(Object value) {
        if (!(value instanceof List<?> ids) || ids.isEmpty() || new HashSet<>(ids).size() != ids.size()
                || !ids.stream().allMatch(id -> id instanceof String text && ID.matcher(text).matches())) {
            throw new IllegalArgumentException("请选择要删除的本地数据包。");
        }
        return ids;
    }

    private static List<?> select(Map<String, Object> args) {
        List<?> selected = validateIds(args.get("ids"));
        Set<?> observed = new HashSet<>((List<?>) args.get("observed"));
        if (!observed.containsAll(selected)) {
            throw new IllegalArgumentException("本地数据已变化，请重新预览后再删除。");
        }
        return selected;
    }

    private static boolean checkBusy(Map<String, Object> args) {
        Set<?> identities = new HashSet<>((List<?>) args.get("identities"));
        if (((List<?>) args.get("verifying")).stream().anyMatch(identities::contains)
                || ((List<?>) args.get("moving")).stream().anyMatch(identities::contains)) {
            throw new IllegalArgumentException("这些数据包正在校验或落盘，请稍后再删除。");
        }
        Set<?> paths = new HashSet<>((List<?>) args.get("paths"));
        if (rows(args).stream().anyMatch(task -> DownloadManagement.inProgress(task.get("status"))
                && paths.contains(task.get("file")))) {
            throw new IllegalArgumentException("这些数据包正在下载，请暂停或取消相关任务后再删除。");
        }
        return true;
    }

    private static List<String> authorizeRepair(Map<String, Object> args) {
        Map<?, ?> trusted = (Map<?, ?>) args.get("trusted");
        List<String> identities = new ArrayList<>();
        for (Map<String, Object> entry : rows(args)) {
            String identity = (String) entry.get("info_hash");
            if (identity == null || !Objects.equals(entry, trusted.get(identity))) {
                throw new IllegalArgumentException("Repair entry is not trusted");
            }
            identities.add(identity);
        }
        return identities;
    }
}
