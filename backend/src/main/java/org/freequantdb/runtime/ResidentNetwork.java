package org.freequantdb.runtime;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.easytier.EasyTierConnections;
import org.freequantdb.infrastructure.easytier.EasyTierHostSessions;
import org.freequantdb.infrastructure.easytier.EasyTierManagedNetworks;
import org.freequantdb.infrastructure.easytier.EasyTierProfileRegistry;
import org.freequantdb.infrastructure.easytier.EasyTierPublicConfig;
import org.freequantdb.infrastructure.network.NetworkProfiles;

import java.nio.file.Path;
import java.util.*;
import org.freequantdb.modules.catalog.model.CatalogLocation;

/** Private EasyTier resources belong to the same root and owner as the torrent session. */
public final class ResidentNetwork implements AutoCloseable {
    @org.springframework.stereotype.Component
    public record Services(
            AsyncOperations asyncOperations,
            EasyTierConnections easyTierConnections,
            EasyTierHostSessions easyTierHostSessions,
            EasyTierManagedNetworks easyTierManagedNetworks,
            EasyTierProfileRegistry easyTierProfileRegistry,
            EasyTierPublicConfig easyTierPublicConfig,
            NetworkProfiles networkProfiles) {}

    private final Services services;

    private final LocalRuntime.Root root;
    private final Map<String,Object> options;
    private final boolean supported;

    ResidentNetwork(LocalRuntime.Root root, String owner,
            Services services) {
        this.services = services;
        this.root = root;
        String os = System.getProperty("os.name");
        String platform = os.startsWith("Windows") ? "win32" : os.equals("Linux") ? "linux" : "unknown";
        supported = !"unknown".equals(platform);
        var args = new HashMap<String,Object>();
        args.put("owner",owner);
        args.put("supported",supported);
        args.put("platform",platform);
        args.put("root",root.path());
        args.put("directory",Path.of(root.path(),".state").toString());
        args.put("cache",Path.of(root.path(),".state/cache").toString());
        if (supported) {
            for (String kind : List.of("hosts","connections")) {
                String path = ((String) services.easyTierProfileRegistry().easytierPrivatePath(Map.of("root",root.path(),"id","legacy","kind",kind,
                        "appdata",System.getenv().getOrDefault("LOCALAPPDATA",System.getProperty("user.home")))));
                args.put(kind,Path.of(path).getParent().toString());
            }
        }
        options = Map.copyOf(args);
    }

    void bindSharingPort(java.util.function.Supplier<Integer> sharingPort) {
        if (supported) services.easyTierConnections().bindSharingPort((String) options.get("owner"), sharingPort);
    }

    void restore(Map<String,Object> settings) {
        if (!supported || !Boolean.TRUE.equals(settings.get("easytier_public_enabled"))) return;
        var args = new HashMap<>(options);
        args.put("enabled",true);
        args.put("profile",settings.getOrDefault("easytier_profile_id","public"));
        services.easyTierConnections().connectionRestore(args);
    }

    List<List<?>> endpoints() {
        return supported ? ((List<List<?>>) services.easyTierConnections().connectionEndpoints(options)) : List.of();
    }

    private Map<String,Object> request(Map<String,Object> body) {
        if (!supported) throw new IllegalArgumentException("EasyTier requires the local host");
        root.path();
        var args = new HashMap<>(options);
        args.put("input", body);
        if (body.containsKey("id")) args.put("id", body.get("id"));
        return args;
    }

    public enum Credential { ISSUE, LIST, REVOKE }

    @SuppressWarnings("unchecked")
    public synchronized Object networkList(Map<String,Object> body) {
        var args = request(body);
        return services.asyncOperations().await(services.easyTierManagedNetworks().networkList(args)).get("value");
    }

    @SuppressWarnings("unchecked")
    public synchronized Object networkGet(Map<String,Object> body) {
        var args = request(body);
        return services.asyncOperations().await(services.easyTierManagedNetworks().networkGet(args)).get("value");
    }

    @SuppressWarnings("unchecked")
    public synchronized Object networkSave(Map<String,Object> body) {
        var args = request(body);
        return services.asyncOperations().await(services.easyTierManagedNetworks().networkSave(args)).get("value");
    }

    @SuppressWarnings("unchecked")
    public synchronized Object profile(Map<String,Object> body, boolean save) {
        var args = request(body);
        return (save ? services.asyncOperations().await(services.easyTierManagedNetworks().managedSave(args)).get("value") : services.asyncOperations().await(services.easyTierManagedNetworks().managedGet(args)).get("value"));
    }

    @SuppressWarnings("unchecked")
    public synchronized Object clientProfileGet(Map<String,Object> body) {
        var args = request(body);
        return Map.of("profile",services.asyncOperations().await(services.easyTierProfileRegistry().profileGet(args)).get("value"));
    }

    @SuppressWarnings("unchecked")
    public synchronized Object clientProfileSave(Map<String,Object> body) {
        var args = request(body);
        var profile = new HashMap<>(body);
        profile.remove("id");
        args.put("profile",profile);
        return Map.of("profile",services.asyncOperations().await(services.easyTierProfileRegistry().profileSave(args)).get("value"));
    }

    @SuppressWarnings("unchecked")
    public synchronized Object clientProfileRemove(Map<String,Object> body) {
        var args = request(body);
        services.asyncOperations().await(services.easyTierProfileRegistry().profileRemove(args)).get("value");
        return Map.of("profiles",services.asyncOperations().await(services.easyTierProfileRegistry().profileList(options)).get("value"));
    }

    @SuppressWarnings("unchecked")
    public synchronized Object clientProfiles(Map<String,Object> body) {
        var args = request(body);
        return Map.of("profiles",services.asyncOperations().await(services.easyTierProfileRegistry().profileList(options)).get("value"));
    }

    @SuppressWarnings("unchecked")
    public synchronized Object publicStatus(Map<String,Object> body) {
        var args = request(body);
        return services.easyTierConnections().connectionStatus(options);
    }

    @SuppressWarnings("unchecked")
    public synchronized Object publicSet(Map<String,Object> body) {
        var args = request(body);
        args.put("enable",body.get("enabled"));
        args.put("requestedProfile",body.get("profile_id"));
        Map<String,Object> plan = ((Map<String,Object>) services.easyTierConnections().connectionPrepare(args));
        if (Boolean.TRUE.equals(plan.get("unchanged"))) return services.easyTierConnections().connectionStatus(options);
        root.updateSettings(Map.of("easytier_public_enabled",plan.get("enabled"),"easytier_profile_id",plan.get("profile")));
        args.put("ticket",plan.get("ticket"));
        return services.easyTierConnections().connectionApply(args);
    }

    @SuppressWarnings("unchecked")
    public synchronized Object publicRefresh(Map<String,Object> body) {
        var args = request(body);
        args.put("options",body);
        args.put("default_source",root.defaultSource());
        String selected = ((String) services.easyTierPublicConfig().publicRefreshSource(args));
        if (selected == null) {
            Object config = services.easyTierPublicConfig().readPublicConfig(args);
            return Map.of("public_config",services.networkProfiles().networkPublicSummary(Map.of("config",config)));
        }
        String base = CatalogLocation.root(selected);
        Object config = services.asyncOperations().await(services.easyTierPublicConfig().fetchPublicConfig(Map.of("base",base))).get("value");
        return services.asyncOperations().await(services.easyTierPublicConfig().storePublicConfig(Map.of("root",root.path(),"source",base,"config",config)));
    }

    @SuppressWarnings("unchecked")
    public synchronized Object invitation(Map<String,Object> body, boolean sharedAuth) {
        var args = request(body);
        Map<String,Object> host = (Map<String,Object>)services.asyncOperations().await(services.easyTierManagedNetworks().hostLoad(args)).get("value");
        if (sharedAuth) {
            if (!"shared_password".equals(host.get("auth_mode")))
                throw new IllegalArgumentException("独立凭据网络不允许导出共享密码。");
            return Map.of("auth",Map.of("network_name",host.get("network_name"),
                    "network_secret",host.get("network_secret")));
        }
        Map<String,Object> running = ((Map<String,Object>) services.easyTierHostSessions().hostStatus(args));
        if (!"online".equals(running.get("state")) || !(running.get("port") instanceof Number port)
                || port.intValue() < 1 || !(running.get("virtual_ip") instanceof String ip)
                || !Objects.equals(host.get("network_name"),running.get("network_name")))
            throw new IllegalArgumentException("请先启动该网络并等待节点上线。");
        var profileView = (Map<?,?>)services.asyncOperations().await(services.easyTierManagedNetworks().networkGet(args)).get("value");
        return Map.of("name",profileView.get("name"),"network_name",host.get("network_name"),
                "bootstrap",host.get("bootstrap"),"ipv4_subnet",host.get("ipv4_subnet"),
                "auth_mode",host.get("auth_mode"),"node",Map.of("ip",ip,"port",port));
    }

    @SuppressWarnings("unchecked")
    public synchronized Object hostStatus(Map<String,Object> body) {
        var args = request(body);
        Object status = services.easyTierHostSessions().hostStatus(args);
        return body.containsKey("id") ? status : Map.of("hosts",status);
    }

    @SuppressWarnings("unchecked")
    public synchronized Object host(Map<String,Object> body, boolean start, String session) {
        var args = request(body);
        args.put("session",session);
        services.easyTierHostSessions().hostAuthorize(args);
        return (start ? services.easyTierHostSessions().hostStart(args) : services.easyTierHostSessions().hostStop(args));
    }

    @SuppressWarnings("unchecked")
    public synchronized Object credential(Map<String,Object> body, Credential operation) {
        var args = request(body);
        var action = operation.name().toLowerCase(java.util.Locale.ROOT);
        args.put("action",action);
        args.put("ttl",body.get("ttl"));
        args.put("reusable",body.get("reusable"));
        args.put("credential",body.get("credential_id"));
        Object reply = services.asyncOperations().await(services.easyTierHostSessions().hostCredentials(args)).get("value");
        if ("issue".equals(action)) {
            Map<String,Object> info = ((Map<String,Object>) services.easyTierHostSessions().hostStatus(args));
            var auth = new LinkedHashMap<>((Map<String,Object>)reply);
            auth.put("network_name",info.get("network_name"));
            return Map.of("auth",auth);
        }
        return Map.of("list".equals(action) ? "credentials" : "revoked",reply);
    }

    @Override public void close() {
        try { services.easyTierConnections().connectionClose(options); }
        finally { services.asyncOperations().await(services.easyTierHostSessions().hostClose(options)); }
    }
}
