package org.freequantdb.core.torrent;

import com.frostwire.jlibtorrent.Address;
import com.frostwire.jlibtorrent.SettingsPack;
import com.frostwire.jlibtorrent.alerts.Alert;
import com.frostwire.jlibtorrent.swig.settings_pack.bool_types;
import com.frostwire.jlibtorrent.swig.settings_pack.int_types;
import com.frostwire.jlibtorrent.swig.settings_pack.string_types;

import java.util.LinkedHashMap;
import java.util.Map;

final class TorrentSessionSettings {
    static final String DHT_BOOTSTRAP = "dht.libtorrent.org:25401,dht.transmissionbt.com:6881,dht.ftorrent.com:51420";

    private static final Map<String, Integer> BOOLEANS = Map.ofEntries(
            bool(bool_types.enable_dht), bool(bool_types.enable_lsd),
            bool(bool_types.enable_natpmp), bool(bool_types.enable_upnp),
            bool(bool_types.enable_outgoing_tcp), bool(bool_types.enable_incoming_tcp),
            bool(bool_types.enable_outgoing_utp), bool(bool_types.enable_incoming_utp),
            bool(bool_types.enable_ip_notifier), bool(bool_types.close_redundant_connections),
            bool(bool_types.allow_multiple_connections_per_ip),
            bool(bool_types.dht_restrict_routing_ips), bool(bool_types.dht_restrict_search_ips),
            bool(bool_types.listen_system_port_fallback));

    private static final Map<String, Integer> INTEGERS = Map.ofEntries(
            integer(int_types.upload_rate_limit), integer(int_types.download_rate_limit),
            integer(int_types.connections_limit), integer(int_types.max_retry_port_bind),
            integer(int_types.peer_connect_timeout), integer(int_types.utp_connect_timeout),
            integer(int_types.min_reconnect_time), integer(int_types.dht_block_ratelimit));

    private static final Map<String, Integer> STRINGS = Map.of(
            "listen_interfaces", string_types.listen_interfaces.swigValue(),
            "outgoing_interfaces", string_types.outgoing_interfaces.swigValue(),
            "dht_bootstrap_nodes", string_types.dht_bootstrap_nodes.swigValue());

    private TorrentSessionSettings() {}

    static SettingsPack startup(String listen, boolean discovery, String overlay, String bootstrap,
                                int uploadLimit, int downloadLimit, int connectionsLimit) {
        return startup(listen, discovery, overlay, bootstrap, uploadLimit, downloadLimit, connectionsLimit, null);
    }

    static SettingsPack startup(String listen, boolean discovery, String overlay, String bootstrap,
                                int uploadLimit, int downloadLimit, int connectionsLimit,
                                Map<String, Object> overrides) {
        SettingsPack settings = network(listen, discovery, overlay);
        settings.setBoolean(bool_types.allow_multiple_connections_per_ip.swigValue(), true)
                .uploadRateLimit(uploadLimit).downloadRateLimit(downloadLimit).connectionsLimit(connectionsLimit);
        settings.setBoolean(bool_types.announce_to_all_tiers.swigValue(), true);
        settings.setInteger(int_types.min_reconnect_time.swigValue(), 1);
        settings.setInteger(int_types.alert_mask.swigValue(), Alert.ERROR_NOTIFICATION
                .or_(Alert.STORAGE_NOTIFICATION).or_(Alert.STATUS_NOTIFICATION).or_(Alert.DHT_NOTIFICATION).to_int());
        settings.alertQueueSize(Math.max(2048, connectionsLimit));
        settings.setMaxMetadataSize(TorrentValidation.MAX_METADATA);
        // An overlay must never use the public DHT, even if later asked to reconnect.
        settings.setDhtBootstrapNodes(overlay == null ? bootstrap : "");
        if (overrides != null && !overrides.isEmpty()) applyUpdates(settings, overrides, overlay != null);
        return settings;
    }

    static SettingsPack network(String listen, boolean discovery, String overlay) {
        if (overlay != null) {
            if (overlay.contains("%") || !Address.isValid(overlay))
                throw new IllegalArgumentException("An overlay listener requires a concrete unicast IP address");
            var ip = new Address(overlay);
            if (ip.isUnspecified() || ip.isMulticast() || ip.toString().startsWith("::ffff:"))
                throw new IllegalArgumentException("An overlay listener requires a concrete unicast IP address");
            listen = ip.isV4() ? ip + ":0" : "[" + ip + "]:0";
            discovery = false;
        } else if (discovery && listen.startsWith("0.0.0.0:")) {
            listen += ",[::]:" + listen.substring("0.0.0.0:".length());
        }
        String host = listen.substring(0, listen.indexOf(',') >= 0 ? listen.indexOf(',') : listen.length());
        host = host.substring(0, host.lastIndexOf(':')).replace("[", "").replace("]", "");
        boolean portMapping = discovery && !new Address(host).isLoopback();
        SettingsPack settings = new SettingsPack().listenInterfaces(listen)
                .setBoolean(bool_types.enable_natpmp.swigValue(), portMapping)
                .setBoolean(bool_types.enable_upnp.swigValue(), portMapping)
                .setBoolean(bool_types.enable_incoming_utp.swigValue(), overlay == null)
                .setBoolean(bool_types.enable_outgoing_utp.swigValue(), overlay == null);
        settings.setEnableDht(discovery);
        settings.setEnableLsd(discovery);
        if (overlay != null) {
            settings.setString(string_types.outgoing_interfaces.swigValue(), overlay);
            settings.setBoolean(bool_types.listen_system_port_fallback.swigValue(), false);
            settings.maxRetryPortBind(0);
        }
        return settings;
    }

    static SettingsPack updates(Map<String, Object> values, boolean overlay) {
        var settings = new SettingsPack();
        applyUpdates(settings, values, overlay);
        return settings;
    }

    private static void applyUpdates(SettingsPack settings, Map<String, Object> values, boolean overlay) {
        values.forEach((key, value) -> {
            if (BOOLEANS.containsKey(key) && value instanceof Boolean enabled) {
                if (overlay && enabled && (key.equals("enable_dht") || key.equals("enable_lsd")
                        || key.equals("enable_upnp") || key.equals("enable_natpmp")
                        || key.equals("enable_incoming_utp") || key.equals("enable_outgoing_utp")
                        || key.equals("listen_system_port_fallback")))
                    throw new IllegalArgumentException("Overlay discovery is disabled");
                settings.setBoolean(BOOLEANS.get(key), enabled);
            } else if (INTEGERS.containsKey(key) && value instanceof Number number && number.intValue() >= 0) {
                if (overlay && key.equals("max_retry_port_bind") && number.intValue() != 0)
                    throw new IllegalArgumentException("Overlay cannot retry on a different port");
                settings.setInteger(INTEGERS.get(key), number.intValue());
            } else if (STRINGS.containsKey(key) && value instanceof String string && !overlay) {
                settings.setString(STRINGS.get(key), string);
            } else {
                throw new IllegalArgumentException("Invalid native setting: " + key);
            }
        });
    }

    static Map<String, Object> view(SettingsPack nativeSettings) {
        Map<String, Object> result = new LinkedHashMap<>();
        BOOLEANS.forEach((name, option) -> result.put(name, nativeSettings.getBoolean(option)));
        INTEGERS.forEach((name, option) -> result.put(name, nativeSettings.getInteger(option)));
        STRINGS.forEach((name, option) -> result.put(name, nativeSettings.getString(option)));
        // v2.1 removed this deprecated setting. Global limits still apply to LAN peers.
        result.put("ignore_limits_on_local_network", false);
        return result;
    }

    private static Map.Entry<String, Integer> bool(bool_types setting) {
        return Map.entry(setting.toString(), setting.swigValue());
    }

    private static Map.Entry<String, Integer> integer(int_types setting) {
        return Map.entry(setting.toString(), setting.swigValue());
    }
}
