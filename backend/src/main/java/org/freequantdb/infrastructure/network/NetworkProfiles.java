package org.freequantdb.infrastructure.network;

import org.freequantdb.interfaces.sdk.ManagementDomain;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.springframework.stereotype.Service;

@Service
public class NetworkProfiles implements ManagementDomain {
    private static final Pattern ENDPOINT = Pattern.compile("(tcp|udp|wss)://([A-Za-z0-9.-]+)(?::([0-9]{1,5}))?");
    private static final String ENDPOINT_ERROR = "组网入口支持 TCP、UDP 和 WSS。端口范围为 1–65535，WSS 可省略端口。";
    private static final Set<String> NETWORK_FIELDS = Set.of("network_name", "network_secret", "ipv4_subnet");
    private static final Set<String> FIELDS = Set.of("virtual_ip", "bootstrap", "public_bootstrap", "auth_mode",
            "credentials", "instance_dir", "peer_file", "catalog", "package", "public_network");

    public Set<String> operations() { return Set.of("network.bootstrap", "network.public_config", "network.profile_form",
            "network.display_name", "network.role_error", "network.configuration_error", "network.subnet",
            "network.virtual_ip", "network.profile_change", "network.credential_request", "network.client_form",
            "network.public_summary", "network.auth_fields", "network.credentials", "network.seed_status", "network.profile_request", "network.host_auth"); }

    public Object handle(String op, Map<String, Object> a) {
        return switch (op) {
            case "network.bootstrap" -> endpoints(a.get("endpoints"), Boolean.TRUE.equals(a.get("allowEmpty")));
            case "network.public_config" -> publicConfig(map(a.get("config")));
            case "network.profile_form" -> profileForm(map(a.get("profile")));
            case "network.display_name" -> displayName(a.get("value"));
            case "network.role_error" -> roleError(a);
            case "network.configuration_error" -> configurationError(a);
            case "network.subnet" -> subnet(a.get("value"), Boolean.TRUE.equals(a.get("shared")));
            case "network.virtual_ip" -> interfaceAddress(a.get("value"));
            case "network.client_form" -> clientForm(a.get("profile"));
            case "network.profile_request" -> profileRequest(a);
            case "network.host_auth" -> hostAuth(a);
            case "network.credentials" -> credentials(a);
            case "network.seed_status" -> seedStatus(a);
            case "network.auth_fields" -> authFields(a);
            case "network.public_summary" -> publicSummary(a.get("config"));
            case "network.profile_change" -> change(a);
            case "network.credential_request" -> credential(a);
            default -> throw new IllegalArgumentException("Unknown network profile operation");
        };
    }

    public static boolean text(Object v) {
        return v instanceof String s && !s.isBlank() && s.codePoints().allMatch(c ->
                c == ' ' || (!Character.isISOControl(c) && !Character.isSpaceChar(c)
                    && Character.getType(c) != Character.FORMAT && Character.getType(c) != Character.PRIVATE_USE
                    && Character.getType(c) != Character.UNASSIGNED && Character.getType(c) != Character.SURROGATE));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(Object v) {
        if (!(v instanceof Map<?, ?>)) throw new IllegalArgumentException("请提交一份组网配置。");
        return (Map<String, Object>) v;
    }

    private static List<String> endpoints(Object value, boolean allowEmpty) {
        if (!(value instanceof List<?> rows) || (!allowEmpty && rows.isEmpty())) throw new IllegalArgumentException("至少需要一个组网入口。");
        var unique = new LinkedHashMap<String, String>();
        for (Object row : rows) {
            var m = ENDPOINT.matcher(row instanceof String s ? s : "");
            if (!m.matches()) throw new IllegalArgumentException(ENDPOINT_ERROR);
            int port = m.group(3) == null ? ("wss".equals(m.group(1)) ? 443 : 0) : Integer.parseInt(m.group(3));
            if (port < 1 || port > 65535) throw new IllegalArgumentException(ENDPOINT_ERROR);
            unique.putIfAbsent(m.group(1) + "://" + m.group(2).toLowerCase(Locale.ROOT) + ":" + port, (String) row);
        }
        return new ArrayList<>(unique.values());
    }

    private record Cidr(long address, int prefix) {
        long mask() { return (0xffffffffL << (32 - prefix)) & 0xffffffffL; }
        long first() { return address & mask(); }
        long last() { return first() | (mask() ^ 0xffffffffL); }
        boolean overlaps(long first, long last) { return first() <= last && first <= last(); }
        boolean inside(long first, long last) { return first <= first() && last() <= last; }
    }

    private static Cidr cidr(Object v, String error, boolean allowImplicit32) {
        try {
            if (!(v instanceof String s)) throw new IllegalArgumentException();
            String[] parts = s.split("/", -1);
            if (parts.length != 2 && !(allowImplicit32 && parts.length == 1)) throw new IllegalArgumentException();
            int prefix = parts.length == 1 ? 32 : Integer.parseInt(parts[1]);
            if (prefix < 0 || prefix > 32 || parts.length == 2 && !parts[1].equals(Integer.toString(prefix))) throw new IllegalArgumentException();
            String[] bytes = parts[0].split("\\.", -1);
            if (bytes.length != 4) throw new IllegalArgumentException();
            long value = 0;
            for (String item : bytes) {
                int n = Integer.parseInt(item);
                if (n < 0 || n > 255 || !item.equals(Integer.toString(n))) throw new IllegalArgumentException();
                value = (value << 8) | n;
            }
            return new Cidr(value, prefix);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(error);
        }
    }

    private static Object subnet(Object value, boolean shared) {
        String error = shared ? "公开网络需要有效的 IPv4 子网。" : "请填写有效的 IPv4 子网，例如 10.77.0.0/24。";
        var n = cidr(value, error, true);
        if (n.address() != n.first()) throw new IllegalArgumentException(error);
        boolean internal = n.inside(0x0a000000L, 0x0affffffL) || n.inside(0xac100000L, 0xac1fffffL) ||
                           n.inside(0xc0a80000L, 0xc0a8ffffL);
        if (!internal || n.prefix() < 16 || n.prefix() > (shared ? 24 : 30) || n.overlaps(0x0a000200L, 0x0a0002ffL)) {
            throw new IllegalArgumentException(shared ? "公开网络需要 /16 至 /24 的私有 IPv4 子网，并避开隔离 NAT 网段。" :
                    "请选择 /16 至 /30 的私有 IPv4 子网，并避开隔离 NAT 网段。");
        }
        return value;
    }

    public static String subnetOfInterface(Object value) {
        var net = cidr(value, "虚拟地址必须是带子网前缀的 IPv4 地址。", true);
        long first = net.first();
        return (first >>> 24) + "." + ((first >>> 16) & 255) + "." + ((first >>> 8) & 255) + "."
                + (first & 255) + "/" + net.prefix();
    }

    private static Object interfaceAddress(Object value) {
        var n = cidr(value, "虚拟地址必须是带子网前缀的 IPv4 地址。", true);
        if (n.address() == n.first() || n.address() == n.last()) throw new IllegalArgumentException("虚拟地址必须是带子网前缀的主机 IPv4 地址。");
        if (n.overlaps(0, 0xffffffL) || n.overlaps(0x0a000200L, 0x0a0002ffL) || n.overlaps(0x7f000000L, 0x7fffffffL)
                || n.overlaps(0xa9fe0000L, 0xa9feffffL) || n.overlaps(0xe0000000L, 0xffffffffL)) {
            throw new IllegalArgumentException("虚拟子网 (overlay subnet) 与保留地址或隔离 NAT 网段重叠。");
        }
        return value;
    }

    private static Object publicConfig(Map<String, Object> config) {
        var keys = new HashSet<>(config.keySet());
        keys.removeAll(NETWORK_FIELDS);
        if (!keys.equals(Set.of("schema_version", "bootstrap")) || !Integer.valueOf(1).equals(config.get("schema_version")))
            throw new IllegalArgumentException("公共组网配置的版本或字段有误。");
        if ((config.containsKey("network_secret") || config.containsKey("ipv4_subnet")) && !config.keySet().containsAll(NETWORK_FIELDS))
            throw new IllegalArgumentException("公开网络配置必须同时包含网络名、公开口令和 IPv4 子网。");
        for (String key : List.of("network_name", "network_secret"))
            if (config.containsKey(key) && !text(config.get(key))) throw new IllegalArgumentException("公开网络名称和口令必须是单行文本。");
        if (config.containsKey("ipv4_subnet")) subnet(config.get("ipv4_subnet"), true);
        var out = new LinkedHashMap<>(config);
        out.put("bootstrap", endpoints(config.get("bootstrap"), true));
        return out;
    }

    private static Object profileForm(Map<String, Object> p) {
        if (p.containsKey("public_network")) {
            if (!Boolean.TRUE.equals(p.get("public_network"))) throw new IllegalArgumentException("公开网络模式需要设置 public_network = true。");
            if (!p.containsKey("instance_dir") || !Set.of("public_network", "instance_dir", "catalog", "package").containsAll(p.keySet()))
                throw new IllegalArgumentException("加入公开网络只需要实例目录，并可选填磁力目录和下载包。");
        } else {
            if (!p.keySet().containsAll(Set.of("virtual_ip", "credentials", "instance_dir")) || !FIELDS.containsAll(p.keySet()))
                throw new IllegalArgumentException("组网配置的字段有误。请填写虚拟地址、组网入口、凭据文件和实例目录。");
            if (p.containsKey("public_bootstrap") && !(p.get("public_bootstrap") instanceof Boolean))
                throw new IllegalArgumentException("是否使用公共组网入口需要使用布尔值。");
            Object mode = p.getOrDefault("auth_mode", "shared_password");
            if (!"shared_password".equals(mode) && !"credential".equals(mode)) throw new IllegalArgumentException("请选择共享网络密码或独立入网凭据。");
        }
        for (var entry : p.entrySet()) {
            if (!Set.of("public_network", "public_bootstrap", "bootstrap").contains(entry.getKey()) && !text(entry.getValue())) {
                throw new IllegalArgumentException("组网配置字段 " + entry.getKey() + " 需要填写单行文本。");
            }
        }
        return p.getOrDefault("auth_mode", "shared_password");
    }

    private static Object clientForm(Object value) {
        var required = Set.of("name", "credentials", "bootstrap", "ipv4_subnet");
        if (!(value instanceof Map<?, ?> p) || !p.keySet().containsAll(required) ||
                !Set.of("name", "credentials", "bootstrap", "ipv4_subnet", "auth_mode", "virtual_ip", "peer_file").containsAll(p.keySet())) {
            throw new IllegalArgumentException("请填写连接名称、IPv4 子网、组网入口和本机凭据文件。");
        }
        if (!text(p.get("name"))) throw new IllegalArgumentException("请填写单行连接名称。");
        Object mode = p.containsKey("auth_mode") ? p.get("auth_mode") : "shared_password";
        if (!"shared_password".equals(mode) && !"credential".equals(mode))
            throw new IllegalArgumentException("请选择共享网络密码或独立入网凭据。");
        Object network = subnet(p.get("ipv4_subnet"), false);
        var out = new LinkedHashMap<String, Object>();
        out.put("name", ((String) p.get("name")).strip());
        out.put("auth_mode", mode);
        out.put("ipv4_subnet", network);
        out.put("credentials", p.get("credentials"));
        out.put("bootstrap", endpoints(p.get("bootstrap"), false));
        Object address = p.get("virtual_ip");
        if (address != null && !"".equals(address)) {
            var host = cidr(address, "请填写带子网前缀的虚拟 IPv4 地址。", false);
            var net = cidr(network, "请填写有效 IPv4 子网。", false);
            if (host.prefix() != net.prefix() || host.first() != net.first() || host.address() == host.first() ||
                    host.address() == host.last()) throw new IllegalArgumentException("虚拟地址必须是该子网中的主机地址，并使用相同前缀。");
            out.put("virtual_ip", address);
        }
        if (p.get("peer_file") != null && !"".equals(p.get("peer_file"))) out.put("peer_file", p.get("peer_file"));
        return out;
    }

    private static Object publicSummary(Object value) {
        if (value == null) return null;
        var p = map(value);
        var out = new LinkedHashMap<String, Object>();
        for (String key : List.of("schema_version", "bootstrap", "network_name", "ipv4_subnet"))
            if (p.containsKey(key)) out.put(key, p.get(key));
        out.put("join_supported", text(p.get("ipv4_subnet")) && p.get("bootstrap") instanceof List<?> nodes && !nodes.isEmpty());
        return out;
    }

    private static Object authFields(Map<String, Object> a) {
        if (!"shared_password".equals(a.get("mode"))) throw new IllegalArgumentException("请为成员发放独立入网凭据。");
        return List.of("network_name", "network_secret");
    }

    private static String displayName(Object value) {
        if (!text(value)) throw new IllegalArgumentException("请填写组网显示名称，使用单行文本。");
        return ((String) value).strip();
    }

    private static Object profileRequest(Map<String, Object> a) {
        var keys = new HashSet<>((List<?>) a.get("fields"));
        String operation = (String) a.get("action");
        String platform = (String) a.get("platform");
        if ("read".equals(operation)) {
            if (!Set.of("role").containsAll(keys)) throw new IllegalArgumentException("请提交要读取的组网设置。");
        } else if ("save".equals(operation)) {
            if (!"linux".equals(platform)) throw new IllegalArgumentException("EasyTier 隔离实例需要 Linux。");
            if (!keys.contains("profile") || !Set.of("role", "profile").containsAll(keys)) throw new IllegalArgumentException("请提交一份组网配置。");
        } else if ("network".equals(operation)) {
            if (!keys.containsAll(Set.of("name", "profile")) || !Set.of("id", "auth", "name", "profile").containsAll(keys))
                throw new IllegalArgumentException("请提交本机组网的显示名称和配置。");
            if (!Set.of("linux", "win32").contains(platform)) throw new IllegalArgumentException("EasyTier 组网管理需要 Linux 或 Windows。");
            if (keys.contains("auth") && (keys.contains("id") || !Boolean.TRUE.equals(a.get("canGenerate"))))
                throw new IllegalArgumentException("仅在新建组网时可生成本机凭据，请选择生成凭据或使用现有凭据文件。");
            return !keys.contains("id");
        } else {
            throw new IllegalArgumentException("Unknown profile operation");
        }
        return role(a);
    }

    private static Object hostAuth(Map<String, Object> a) {
        if (!Boolean.TRUE.equals(a.get("text")) || !(a.get("fields") instanceof List<?> keys) ||
                !keys.contains("network_name") || !Set.of("network_name", "network_secret").containsAll(keys))
            throw new IllegalArgumentException("请填写真实组网名称，网络密码可留空自动生成。");
        return true;
    }

    private static Object credentials(Map<String, Object> a) {
        Object mode = a.get("mode");
        if (!"shared_password".equals(mode) && !"credential".equals(mode))
            throw new IllegalArgumentException("请选择共享网络密码或独立入网凭据。");
        String required = "credential".equals(mode) ? "credential" : "network_secret";
        if (!(a.get("fields") instanceof List<?> fields) || !new HashSet<>(fields).equals(Set.of("network_name", required))
                || !Boolean.TRUE.equals(a.get("validText"))) throw new IllegalArgumentException("凭据文件必须包含 network_name 和 " + required + "。");
        return true;
    }

    private static Object seedStatus(Map<String, Object> a) {
        String unavailable = "做种控制服务暂不可用，请稍后重试。";
        var fields = Set.of("enabled", "network_name", "ip", "port", "error");
        if (!(a.get("response") instanceof Map<?, ?> reply) || !reply.keySet().equals(Set.of("ok", "status")) ||
                !Boolean.TRUE.equals(reply.get("ok")) || !(reply.get("status") instanceof Map<?, ?> state) ||
                !state.keySet().containsAll(fields) || state.size() != fields.size() + (state.containsKey("starting") ? 1 : 0) ||
                !(state.get("enabled") instanceof Boolean) || state.containsKey("starting") && !(state.get("starting") instanceof Boolean))
            throw new IllegalArgumentException(unavailable);
        if (state.get("network_name") != null && (!(state.get("network_name") instanceof String network) ||
                network.isEmpty() || network.codePointCount(0, network.length()) > 128 || !text("x" + network))) throw new IllegalArgumentException(unavailable);
        if (state.get("ip") != null || state.get("port") != null) {
            if (!Boolean.TRUE.equals(a.get("privateEndpoint")) || !(state.get("port") instanceof Integer port) || port < 1 || port > 65535)
                throw new IllegalArgumentException(unavailable);
        }
        Object message = state.get("error");
        if (message != null && !(message instanceof String)) throw new IllegalArgumentException(unavailable);
        var view = new LinkedHashMap<String, Object>();
        for (String key : fields) view.put(key, state.get(key));
        view.put("starting", Boolean.TRUE.equals(state.get("starting")));
        view.put("error", message == null || message.equals("") ? null : "无法确认做种服务状态，请检查本机组网服务。");
        return view;
    }

    private static Object role(Map<String, Object> a) {
        if (!a.containsKey("role")) return null;
        if (!"host".equals(a.get("role")) && !"join".equals(a.get("role"))) throw new IllegalArgumentException("请选择组建组网或加入组网。");
        return a.get("role");
    }
    private static String roleError(Map<String, Object> a) {
        if (Boolean.TRUE.equals(a.get("public"))) return "join".equals(a.get("role")) ? null : "公共网络配置只用于加入组网。";
        List<?> fields = (List<?>) a.get("fields");
        if ("host".equals(a.get("role")) && (fields.contains("peer_file") || fields.contains("package"))) return "组建组网无需填写对端节点文件或下载包。";
        if ("join".equals(a.get("role")) && !fields.contains("peer_file")) return "加入组网需要填写对端节点文件。";
        return null;
    }
    private static String configurationError(Map<String, Object> a) {
        if (Boolean.TRUE.equals(a.get("public"))) {
            if (!Boolean.TRUE.equals(a.get("subnet"))) return "暂无完整的公开网络配置。请先刷新公共配置。";
            if (!Boolean.TRUE.equals(a.get("available"))) return "暂无可用的公共组网入口。请刷新公共配置。";
        }
        if (Boolean.TRUE.equals(a.get("usePublic")) && !Boolean.TRUE.equals(a.get("custom")) && !Boolean.TRUE.equals(a.get("available")))
            return "暂无公共组网入口。请刷新公共配置或填写自定义组网入口。";
        return null;
    }
    private static Object change(Map<String, Object> a) {
        if ("edit".equals(a.get("action"))) {
            if (List.of("starting", "online", "stopping").contains(a.getOrDefault("state", ""))) throw new IllegalArgumentException("请先停止组网，再修改此网络的配置。");
            return false;
        }
        if ("public".equals(a.get("id")) || !a.get("id").equals(a.get("selected"))) return false;
        if (Boolean.TRUE.equals(a.get("enabled"))) throw new IllegalArgumentException("请切换或退出当前组网后再删除配置。");
        return true;
    }
    private static Object credential(Map<String, Object> a) {
        Map<String, Object> args = map(a.get("args"));
        if (!args.keySet().equals(Set.of("id", "ttl", "reusable"))) throw new IllegalArgumentException("请填写组网、凭据有效期和使用方式。");
        if (!(args.get("id") instanceof String)) throw new IllegalArgumentException("请选择组网配置。");
        if (!(args.get("ttl") instanceof Integer ttl) || ttl < 60 || ttl > 604800 || !(args.get("reusable") instanceof Boolean))
            throw new IllegalArgumentException("凭据有效期应在 1 分钟至 7 天之间。");
        return args.get("id");
    }
}
