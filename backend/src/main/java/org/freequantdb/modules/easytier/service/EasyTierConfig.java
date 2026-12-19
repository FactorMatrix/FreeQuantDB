package org.freequantdb.modules.easytier.service;

import org.freequantdb.common.SdkOperation;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Build private EasyTier configuration without exposing credentials in process arguments. */
@Service
public class EasyTierConfig {
    private final ObjectMapper mapper;

    public EasyTierConfig(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @SdkOperation("easytier.config_no_tun")
    public Object configNoTun(Map<String, Object> args) {
        return easyTierConfig(Step.CONFIG_NO_TUN, args);
    }

    @SdkOperation("easytier.config_isolated")
    public Object configIsolated(Map<String, Object> args) {
        return easyTierConfig(Step.CONFIG_ISOLATED, args);
    }

    private enum Step {
        CONFIG_NO_TUN, CONFIG_ISOLATED
    }

    private Object easyTierConfig(Step operation, Map<String, Object> args) {
        try {
            return switch (operation) {
                case CONFIG_NO_TUN -> noTun(map(args.get("profile")), args);
                case CONFIG_ISOLATED -> isolated(map(args.get("profile")), map(args.get("auth")), args);
                default -> throw new IllegalArgumentException("Unknown EasyTier configuration operation");
            };
        } catch (JsonProcessingException error) {
            throw new IllegalArgumentException("无法生成 EasyTier 运行配置。");
        }
    }

    private static Map<?, ?> map(Object value) {
        if (value instanceof Map<?, ?> object) return object;
        throw new IllegalArgumentException("Invalid EasyTier configuration");
    }

    private String quoted(Object value) throws JsonProcessingException {
        if (!(value instanceof String)) throw new IllegalArgumentException("Missing EasyTier configuration value");
        return mapper.writeValueAsString(value);
    }

    private void assignment(List<String> lines, String key, Object value) throws JsonProcessingException {
        lines.add(key + " = " + quoted(value));
    }

    private void address(List<String> lines, Object ip, Object dhcp) throws JsonProcessingException {
        if (dhcp == null) {
            lines.add("dhcp = false");
            assignment(lines, "ipv4", ip);
        } else {
            assignment(lines, "dhcp", dhcp);
        }
    }

    private static int port(Object value) {
        if (!(value instanceof Integer number) || number < 1 || number > 65535) {
            throw new IllegalArgumentException("组网端口无效。");
        }
        return number;
    }

    private void peers(List<String> lines, Map<?, ?> profile) throws JsonProcessingException {
        if (!(profile.get("bootstrap") instanceof List<?> urls)) {
            throw new IllegalArgumentException("Invalid EasyTier bootstrap list");
        }
        for (Object url : urls) {
            lines.add("[[peer]]");
            assignment(lines, "uri", url);
        }
    }

    private static void commonFlags(List<String> lines) {
        lines.addAll(List.of("private_mode = true", "enable_exit_node = false", "enable_ipv6 = false",
                "disable_kcp_input = true", "disable_quic_input = true", "relay_network_whitelist = \"\""));
    }

    private static void chain(List<String> lines, String name, int type) {
        lines.addAll(List.of("[[acl.acl_v1.chains]]", "name = \"fqdb-" + name + "\"", "chain_type = " + type,
                "enabled = true", "default_action = 2"));
    }

    private static void rule(List<String> lines, String name) {
        lines.addAll(List.of("[[acl.acl_v1.chains.rules]]", "name = \"fqdb-" + name + "\"",
                "priority = 1000", "enabled = true", "action = 1", "protocol = 1"));
    }

    private String noTun(Map<?, ?> profile, Map<String, Object> args) throws JsonProcessingException {
        var lines = new ArrayList<String>();
        var subnet = args.get("subnet");
        var ip = profile.get("virtual_ip");
        var proxy = args.get("proxy");
        var seedPort = args.get("seedPort");
        var credentialFile = args.get("credentialFile");
        boolean secureMode = "credential".equals(profile.get("auth_mode"));
        boolean joining = secureMode && seedPort == null && credentialFile == null;
        if (secureMode && !joining && credentialFile == null) {
            throw new IllegalArgumentException("独立入网凭据的组网主机需要专用凭据库。");
        }
        lines.add("instance_name = \"fqdb\"");
        assignment(lines, "hostname", args.get("hostname"));
        address(lines, ip, ip == null ? subnet : null);
        if (proxy != null) assignment(lines, "socks5_proxy", "socks5://127.0.0.1:" + port(proxy));
        if (credentialFile != null) assignment(lines, "credential_file", credentialFile);
        lines.addAll(List.of("listeners = []", "[network_identity]"));
        assignment(lines, "network_name", profile.get("network_name"));
        if (!joining) assignment(lines, "network_secret", profile.get("network_secret"));
        if (secureMode) {
            lines.addAll(List.of("[secure_mode]", "enabled = true"));
            if (joining) assignment(lines, "local_private_key", profile.get("credential"));
        }
        peers(lines, profile);
        lines.addAll(List.of("[flags]", "no_tun = true", "bind_device = false"));
        commonFlags(lines);

        // Reject unsolicited connections in no-TUN mode. Hosts open only their BT port.
        chain(lines, "inbound", 1);
        if (seedPort != null) {
            rule(lines, "seed-tcp");
            lines.add("source_ips = [" + quoted(subnet) + "]");
            if (!(ip instanceof String address)) throw new IllegalArgumentException("Missing EasyTier host address");
            lines.add("destination_ips = [" + quoted(address.split("/", 2)[0] + "/32") + "]");
            lines.add("ports = [\"" + port(seedPort) + "\"]");
        }
        chain(lines, "outbound", 2);
        if (seedPort != null || proxy != null) {
            rule(lines, "overlay-tcp");
            lines.add("destination_ips = [" + quoted(subnet) + "]");
            lines.add("stateful = true");
        }
        chain(lines, "forward", 3);
        lines.add("");
        return String.join("\n", lines);
    }

    private String isolated(Map<?, ?> profile, Map<?, ?> auth, Map<String, Object> args) throws JsonProcessingException {
        boolean secure = "credential".equals(profile.get("auth_mode"));
        boolean joining = secure && profile.containsKey("peer_file");
        var credentialFile = args.get("credentialFile");
        if (secure && !joining && credentialFile == null) {
            throw new IllegalArgumentException("独立入网凭据的开启端需要持久化凭据库。");
        }
        var lines = new ArrayList<String>();
        lines.add("instance_name = \"fqdb\"");
        assignment(lines, "hostname", args.getOrDefault("hostname", "fqdb"));
        lines.add("listeners = []");
        address(lines, profile.get("virtual_ip"), args.get("dhcp"));
        if (secure && !joining) assignment(lines, "credential_file", credentialFile);
        lines.add("[network_identity]");
        assignment(lines, "network_name", auth.get("network_name"));
        if (!joining) assignment(lines, "network_secret", auth.get("network_secret"));
        if (secure) {
            lines.addAll(List.of("[secure_mode]", "enabled = true"));
            if (joining) assignment(lines, "local_private_key", auth.get("credential"));
        }
        peers(lines, profile);
        lines.add("[flags]");
        assignment(lines, "dev_name", args.get("interface"));
        commonFlags(lines);
        lines.add("");
        return String.join("\n", lines);
    }
}
