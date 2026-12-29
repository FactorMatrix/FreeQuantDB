package org.freequantdb.infrastructure.torrent;

import org.freequantdb.infrastructure.metainfo.TorrentValidation;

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
    // Omit DHT_NOTIFICATION by default so inbound public DHT traffic does not flood alert queues at scale.
    static final int BASE_ALERT_MASK = Alert.ERROR_NOTIFICATION
            .or_(Alert.PEER_NOTIFICATION)
            .or_(Alert.PORT_MAPPING_NOTIFICATION)
            .or_(Alert.STORAGE_NOTIFICATION)
            .or_(Alert.STATUS_NOTIFICATION)
            .or_(Alert.DHT_OPERATION_NOTIFICATION)
            .to_int();

    private static final Map<String, Integer> BOOLEANS = Map.ofEntries(
            bool(bool_types.enable_dht), bool(bool_types.enable_lsd),
            bool(bool_types.enable_natpmp), bool(bool_types.enable_upnp),
            bool(bool_types.enable_outgoing_tcp), bool(bool_types.enable_incoming_tcp),
            bool(bool_types.enable_outgoing_utp), bool(bool_types.enable_incoming_utp),
            bool(bool_types.enable_ip_notifier), bool(bool_types.close_redundant_connections),
            bool(bool_types.allow_multiple_connections_per_ip),
            bool(bool_types.dht_restrict_routing_ips), bool(bool_types.dht_restrict_search_ips),
            bool(bool_types.listen_system_port_fallback),
            bool(bool_types.announce_to_all_tiers),
            bool(bool_types.incoming_starts_queued_torrents),
            bool(bool_types.dont_count_slow_torrents));

    private static final Map<String, Integer> INTEGERS = Map.ofEntries(
            integer(int_types.upload_rate_limit), integer(int_types.download_rate_limit),
            integer(int_types.connections_limit), integer(int_types.connection_speed),
            integer(int_types.max_retry_port_bind), integer(int_types.max_failcount),
            integer(int_types.peer_connect_timeout), integer(int_types.utp_connect_timeout),
            integer(int_types.min_reconnect_time), integer(int_types.dht_block_ratelimit),
            integer(int_types.dht_upload_rate_limit), integer(int_types.active_seeds),
            integer(int_types.active_downloads), integer(int_types.active_limit),
            integer(int_types.share_ratio_limit), integer(int_types.seed_time_ratio_limit),
            integer(int_types.seed_time_limit),
            integer(int_types.mixed_mode_algorithm));

    private static final Map<String, Integer> STRINGS = Map.of(
            "listen_interfaces", string_types.listen_interfaces.swigValue(),
            "outgoing_interfaces", string_types.outgoing_interfaces.swigValue(),
            "dht_bootstrap_nodes", string_types.dht_bootstrap_nodes.swigValue());

    private TorrentSessionSettings() {}

    static SettingsPack startup(String listen, boolean discovery, String overlay, String bootstrap,
                                int uploadLimit, int downloadLimit, int connectionsLimit) {
        return startup(listen, discovery, overlay, bootstrap, uploadLimit, downloadLimit, connectionsLimit, null, null);
    }

    static SettingsPack startup(String listen, boolean discovery, String overlay, String bootstrap,
                                int uploadLimit, int downloadLimit, int connectionsLimit,
                                Map<String, Object> overrides) {
        return startup(listen, discovery, overlay, bootstrap, uploadLimit, downloadLimit, connectionsLimit, null, overrides);
    }

    static SettingsPack startup(String listen, boolean discovery, String overlay, String bootstrap,
                                int uploadLimit, int downloadLimit, int connectionsLimit,
                                NetworkProfile requestedProfile, Map<String, Object> overrides) {
        NetworkProfile profile = overlay != null ? NetworkProfile.OVERLAY
                : (requestedProfile != null ? requestedProfile : NetworkProfile.HOME);
        SettingsPack settings = network(listen, discovery, overlay);
        applyProfile(settings, profile, connectionsLimit);
        settings.setBoolean(bool_types.allow_multiple_connections_per_ip.swigValue(), true)
                .uploadRateLimit(uploadLimit).downloadRateLimit(downloadLimit);
        settings.setBoolean(bool_types.announce_to_all_tiers.swigValue(), false);
        settings.setBoolean(bool_types.enable_ip_notifier.swigValue(), false);
        settings.setBoolean(bool_types.incoming_starts_queued_torrents.swigValue(), true);
        settings.setBoolean(bool_types.dont_count_slow_torrents.swigValue(), true);
        // Never throttle or deprioritize seeding by share ratio or seed duration.
        settings.setInteger(int_types.share_ratio_limit.swigValue(), Integer.MAX_VALUE);
        settings.setInteger(int_types.seed_time_ratio_limit.swigValue(), Integer.MAX_VALUE);
        settings.setInteger(int_types.seed_time_limit.swigValue(), Integer.MAX_VALUE);
        settings.setInteger(int_types.min_reconnect_time.swigValue(), 60);
        settings.setInteger(int_types.max_failcount.swigValue(), 3);
        // uTP shares bandwidth via LEDBAT peer-proportional pacing so seeding yields to foreground traffic.
        settings.setInteger(int_types.mixed_mode_algorithm.swigValue(), 1);
        settings.setInteger(int_types.alert_mask.swigValue(), BASE_ALERT_MASK);
        settings.alertQueueSize(Math.max(2048, profile.effectiveConnectionsLimit(connectionsLimit)));
        settings.setMaxMetadataSize(TorrentValidation.MAX_METADATA);
        // An overlay must never use the public DHT, even if later asked to reconnect.
        settings.setDhtBootstrapNodes(overlay == null ? bootstrap : "");
        if (overrides != null && !overrides.isEmpty()) applyUpdates(settings, overrides, overlay != null);
        return settings;
    }

    static int alertMask(boolean mutableDhtAlerts) {
        return mutableDhtAlerts ? (BASE_ALERT_MASK | Alert.DHT_NOTIFICATION.to_int()) : BASE_ALERT_MASK;
    }

    private static final int OVERLAY_PORT_BIND_RETRIES = 32;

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
        settings.setEnableLsd(false);
        if (overlay != null) {
            settings.setString(string_types.outgoing_interfaces.swigValue(), overlay);
            settings.setBoolean(bool_types.listen_system_port_fallback.swigValue(), false);
            // Binding an ephemeral :0 port still pairs a UDP socket; retry past occupied UDP ports.
            settings.maxRetryPortBind(OVERLAY_PORT_BIND_RETRIES);
        }
        return settings;
    }

    static void applyProfile(SettingsPack settings, NetworkProfile profile, int configuredConnections) {
        int effectiveConnections = profile.effectiveConnectionsLimit(configuredConnections);
        settings.connectionsLimit(effectiveConnections);
        settings.setInteger(int_types.connection_speed.swigValue(), profile.connectionSpeed());
        settings.setInteger(int_types.dht_upload_rate_limit.swigValue(), profile.dhtUploadRateLimit());
        settings.setInteger(int_types.active_seeds.swigValue(), profile.activeSeeds());
        settings.setInteger(int_types.active_downloads.swigValue(), profile.activeDownloads(effectiveConnections));
        settings.setInteger(int_types.active_limit.swigValue(), profile.activeLimit());
    }

    static SettingsPack updates(Map<String, Object> values, boolean overlay) {
        return updates(values, overlay, 50);
    }

    static SettingsPack updates(Map<String, Object> values, boolean overlay, int currentConnections) {
        var settings = new SettingsPack();
        if (values.containsKey("network_profile")) {
            if (overlay) throw new IllegalArgumentException("Overlay network_profile cannot be changed");
            Object raw = values.get("network_profile");
            if (!(raw instanceof String name)) throw new IllegalArgumentException("network_profile must be a string");
            int targetConnections = values.get("connections_limit") instanceof Number n
                    ? n.intValue() : currentConnections;
            applyProfile(settings, NetworkProfile.parse(name), targetConnections);
        }
        applyUpdates(settings, values, overlay);
        return settings;
    }

    private static void applyUpdates(SettingsPack settings, Map<String, Object> values, boolean overlay) {
        values.forEach((key, value) -> {
            if ("network_profile".equals(key)) return;
            if (BOOLEANS.containsKey(key) && value instanceof Boolean enabled) {
                if (overlay && enabled && (key.equals("enable_dht") || key.equals("enable_lsd")
                        || key.equals("enable_upnp") || key.equals("enable_natpmp")
                        || key.equals("enable_incoming_utp") || key.equals("enable_outgoing_utp")
                        || key.equals("listen_system_port_fallback")))
                    throw new IllegalArgumentException("Overlay discovery is disabled");
                settings.setBoolean(BOOLEANS.get(key), enabled);
            } else if (INTEGERS.containsKey(key) && value instanceof Number number && number.intValue() >= 0) {
                if (overlay && key.equals("max_retry_port_bind") && number.intValue() != OVERLAY_PORT_BIND_RETRIES)
                    throw new IllegalArgumentException("Overlay cannot change max_retry_port_bind");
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
