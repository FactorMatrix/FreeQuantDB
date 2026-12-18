package org.freequantdb.runtime;

import java.nio.file.Path;
import java.util.*;
import org.freequantdb.modules.catalog.model.CatalogLocation;

/** Private EasyTier resources belong to the same root and owner as the torrent session. */
final class ResidentNetwork implements AutoCloseable {
    private final LocalRuntime runtime;
    private final LocalRuntime.Root root;
    private final Map<String,Object> options;
    private final boolean supported;

    ResidentNetwork(LocalRuntime runtime, LocalRuntime.Root root, String owner) {
        this.runtime = runtime;
        this.root = root;
        String os = System.getProperty("os.name");
        String platform = os.startsWith("Windows") ? "win32" : os.equals("Linux") ? "linux" : "unknown";
        supported = !"unknown".equals(platform) && !"1".equals(System.getenv("FQDB_CONTAINER"));
        var args = new HashMap<String,Object>();
        args.put("owner",owner);
        args.put("supported",supported);
        args.put("platform",platform);
        args.put("root",root.path());
        args.put("directory",Path.of(root.path(),".state").toString());
        args.put("cache",Path.of(root.path(),".state/cache").toString());
        if (supported) {
            for (String kind : List.of("hosts","connections")) {
                String path = runtime.call("easytier.private_path", Map.of("root",root.path(),"id","legacy","kind",kind,
                        "appdata",System.getenv().getOrDefault("LOCALAPPDATA",System.getProperty("user.home"))));
                args.put(kind,Path.of(path).getParent().toString());
            }
        }
        options = Map.copyOf(args);
    }

    void restore(Map<String,Object> settings) {
        if (!supported || !Boolean.TRUE.equals(settings.get("easytier_public_enabled"))) return;
        var args = new HashMap<>(options);
        args.put("enabled",true);
        args.put("profile",settings.getOrDefault("easytier_profile_id","public"));
        runtime.call("easytier.connection_restore",args);
    }

    List<List<?>> endpoints() {
        return supported ? runtime.call("easytier.connection_endpoints",options) : List.of();
    }

    private Object read(String op, Map<String,Object> args) {
        return runtime.await("easytier."+op,args).get("value");
    }

    @SuppressWarnings("unchecked")
    synchronized Object action(String name, Map<String,Object> body, String session) {
        if (!supported) throw new IllegalArgumentException("EasyTier requires the local host");
        root.path();
        var args = new HashMap<>(options);
        args.put("input",body);
        if (body.containsKey("id")) args.put("id",body.get("id"));
        switch (name) {
            case "easytier_network_list","easytier_network_get","easytier_network_save":
                return read(name.substring(9),args);
            case "easytier_profile_get","easytier_profile_save":
                return read(name.endsWith("save") ? "managed_save" : "managed_get",args);
            case "easytier_client_profile_get": return Map.of("profile",read("profile_get",args));
            case "easytier_client_profile_save":
                var profile = new HashMap<>(body);
                profile.remove("id");
                args.put("profile",profile);
                return Map.of("profile",read("profile_save",args));
            case "easytier_client_profile_remove":
                read("profile_remove",args);
                return Map.of("profiles",read("profile_list",options));
            case "easytier_client_profiles": return Map.of("profiles",read("profile_list",options));
            case "easytier_public_status": return runtime.call("easytier.connection_status",options);
            case "easytier_public_set":
                args.put("enable",body.get("enabled"));
                args.put("requestedProfile",body.get("profile_id"));
                Map<String,Object> plan = runtime.call("easytier.connection_prepare",args);
                if (Boolean.TRUE.equals(plan.get("unchanged"))) return runtime.call("easytier.connection_status",options);
                root.updateSettings(Map.of("easytier_public_enabled",plan.get("enabled"),"easytier_profile_id",plan.get("profile")));
                args.put("ticket",plan.get("ticket"));
                return runtime.call("easytier.connection_apply",args);
            case "easytier_public_refresh":
                args.put("options",body);
                args.put("default_source",root.defaultSource());
                String selected = runtime.call("network.public_refresh_source",args);
                if (selected == null) {
                    Object config = runtime.call("network.read_public_config",args);
                    return Map.of("public_config",runtime.<Object>call("network.public_summary",Map.of("config",config)));
                }
                String base = CatalogLocation.root(selected);
                Object config = runtime.await("network.fetch_public_config",Map.of("base",base)).get("value");
                return runtime.await("network.store_public_config",Map.of("root",root.path(),"source",base,"config",config));
            case "easytier_host_shared_auth","easytier_host_invite":
                Map<String,Object> host = (Map<String,Object>)read("host_load",args);
                if (name.endsWith("shared_auth")) {
                    if (!"shared_password".equals(host.get("auth_mode")))
                        throw new IllegalArgumentException("独立凭据网络不允许导出共享密码。");
                    return Map.of("auth",Map.of("network_name",host.get("network_name"),
                            "network_secret",host.get("network_secret")));
                }
                Map<String,Object> running = runtime.call("easytier.host_status",args);
                if (!"online".equals(running.get("state")) || !(running.get("port") instanceof Number port)
                        || port.intValue() < 1 || !(running.get("virtual_ip") instanceof String ip)
                        || !Objects.equals(host.get("network_name"),running.get("network_name")))
                    throw new IllegalArgumentException("请先启动该网络并等待节点上线。");
                var profileView = (Map<?,?>)read("network_get",args);
                return Map.of("name",profileView.get("name"),"network_name",host.get("network_name"),
                        "bootstrap",host.get("bootstrap"),"ipv4_subnet",host.get("ipv4_subnet"),
                        "auth_mode",host.get("auth_mode"),"node",Map.of("ip",ip,"port",port));
            case "easytier_host_status":
                Object status = runtime.call("easytier.host_status",args);
                return body.containsKey("id") ? status : Map.of("hosts",status);
            case "easytier_host_start","easytier_host_stop":
                args.put("session",session);
                runtime.call("easytier.host_authorize",args);
                return runtime.call(name.endsWith("start") ? "easytier.host_start" : "easytier.host_stop",args);
            case "easytier_host_credential_issue","easytier_host_credential_list","easytier_host_credential_revoke":
                var action = name.substring(name.lastIndexOf('_')+1);
                args.put("action",action);
                args.put("ttl",body.get("ttl"));
                args.put("reusable",body.get("reusable"));
                args.put("credential",body.get("credential_id"));
                Object reply = read("host_credentials",args);
                if ("issue".equals(action)) {
                    Map<String,Object> info = runtime.call("easytier.host_status",args);
                    var auth = new LinkedHashMap<>((Map<String,Object>)reply);
                    auth.put("network_name",info.get("network_name"));
                    return Map.of("auth",auth);
                }
                return Map.of("list".equals(action) ? "credentials" : "revoked",reply);
            default: throw new IllegalArgumentException("Unsupported EasyTier operation");
        }
    }

    @Override public void close() {
        try { runtime.call("easytier.connection_close",options); }
        finally { runtime.await("easytier.host_close",options); }
    }
}
