package org.freequantdb.interfaces.cli;

import java.util.concurrent.CompletableFuture;

import org.freequantdb.modules.publication.model.AuthoredPackage;
import org.freequantdb.modules.catalog.model.CatalogManifest;
import org.freequantdb.modules.planning.service.PackagePlans;
import org.freequantdb.modules.download.api.DownloadTaskApi;
import org.freequantdb.modules.storage.service.LocalArchiveAggregator;
import org.freequantdb.modules.storage.service.LocalPackageAdoption;
import org.freequantdb.modules.transfer.service.RedundantArchiveCleanup;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.common.SdkOperation;
import org.freequantdb.runtime.ForegroundTransfer;
import org.freequantdb.runtime.LocalRuntime;
import org.freequantdb.runtime.TransferWait;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.PrintStream;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;

/** A finite console command takes the root lock or uses the already authenticated owner. */
@Service
@SuppressWarnings("unchecked")
public final class TransferCli {
    private final AsyncOperations asyncOperations;
    private final AuthoredPackage authoredPackage;
    private final CatalogManifest catalogManifest;
    private final PackagePlans packagePlans;
    private final DownloadTaskApi taskStorage;
    private final LocalPackageAdoption localPackageAdoption;
    private final LocalArchiveAggregator localArchiveAggregator;
    private final RedundantArchiveCleanup redundantArchiveCleanup;

    private final ObjectProvider<LocalRuntime> runtime;
    private final ObjectProvider<ForegroundTransfer> transfers;
    private final TransferWait waits;
    private final ObjectMapper mapper;
    private final AsyncOperations jobs;
    private final ExecutorService commands = Executors.newFixedThreadPool(2);

    public TransferCli(ObjectProvider<LocalRuntime> runtime, ObjectProvider<ForegroundTransfer> transfers,
                       TransferWait waits, ObjectMapper mapper, AsyncOperations jobs,
            AsyncOperations asyncOperations,
            AuthoredPackage authoredPackage,
            CatalogManifest catalogManifest,
            PackagePlans packagePlans,
            DownloadTaskApi taskStorage,
            LocalPackageAdoption localPackageAdoption,
            LocalArchiveAggregator localArchiveAggregator,
            RedundantArchiveCleanup redundantArchiveCleanup) {
        this.asyncOperations = asyncOperations;
        this.authoredPackage = authoredPackage;
        this.catalogManifest = catalogManifest;
        this.packagePlans = packagePlans;
        this.taskStorage = taskStorage;
        this.localPackageAdoption = localPackageAdoption;
        this.localArchiveAggregator = localArchiveAggregator;
        this.redundantArchiveCleanup = redundantArchiveCleanup;
        this.runtime = runtime;
        this.transfers = transfers;
        this.waits = waits;
        this.mapper = mapper;
        this.jobs = jobs;
    }

    @PreDestroy void close() { commands.shutdownNow(); }

    @SdkOperation("cli.transfer")
    public CompletableFuture<Map<String,Object>> cliTransfer(Map<String,Object> args) {
        return jobs.submit(commands, () -> {
            try {
                Object result = execute((String)args.get("command"),(String)args.get("root"),
                        new HashMap<>((Map<String,Object>)args.get("body")));
                return Map.of("value",result);
            } catch (IOException e) {
                throw new IllegalArgumentException(e.getMessage(),e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalArgumentException("Command interrupted",e);
            }
        });
    }

    public void run(String[] argv, PrintStream output) throws IOException, InterruptedException {
        var args = new ArrayList<>(Arrays.asList(argv));
        String directory = null;
        for (int i=0; i<args.size(); i++) {
            if (!Set.of("-d","--data-dir").contains(args.get(i))) continue;
            if (directory!=null || i+1>=args.size()) throw new IllegalArgumentException("Expected one data directory");
            args.remove(i);
            directory = args.remove(i--);
        }
        if (args.isEmpty() || args.contains("-h") || args.contains("--help")) {
            output.println("""
                    fqdb [-d DIRECTORY] plan|download|sync SCOPE
                         [--start-date DATE] [--end-date DATE] [--year YEAR] [--month MONTH]
                         [--granularity auto|day|month|year] [--daily-fallback] [--background]
                    fqdb [-d DIRECTORY] catalog refresh [--source SOURCE]
                    fqdb [-d DIRECTORY] catalog describe DESCRIPTOR --input-file PARQUET
                    fqdb [-d DIRECTORY] aggregate [SCOPE]
                    fqdb concatenate OUTPUT_PARQUET INPUT_PARQUET [INPUT_PARQUET ...]
                    fqdb [-d DIRECTORY] status|tasks
                    fqdb [-d DIRECTORY] settings [--upload-limit BYTES] [--download-limit BYTES]
                         [--discovery on|off] [--listen IP:PORT]
                    fqdb [-d DIRECTORY] subscribe [SCOPE] [--source SOURCE]
                         [--interval SECONDS] [--at TIME] [--timezone ZONE] [--download]
                    fqdb service run [-d DIRECTORY]
                    fqdb provider run [-d DIRECTORY]
                    fqdb mcp [-d DIRECTORY]""");
            return;
        }
        if (args.get(0).equals("gateway")) {
            long ttlSeconds = 30L;
            boolean valid = true;
            for (int i = 1; i < args.size(); i++) {
                String arg = args.get(i);
                if ("--url-only".equals(arg)) continue;
                if ("--ttl".equals(arg) && i + 1 < args.size()) {
                    try { ttlSeconds = Long.parseLong(args.get(++i)); }
                    catch (NumberFormatException bad) { valid = false; }
                    continue;
                }
                valid = false;
            }
            if (valid) {
                var root = runtime.getObject().open(directory,null);
                var endpoint = root.endpoint();
                Map<String,Object> payload = ttlSeconds > 30L
                        ? Map.of("ttl_seconds", Math.min(3600L, ttlSeconds)) : Map.of();
                Map<String,Object> ticket = root.exchange(endpoint,"/api/action/gateway_open", payload);
                output.println(endpoint.get("url") + "/?session=" + ticket.get("session_id"));
                return;
            }
        }
        String command = args.remove(0);
        var body = new LinkedHashMap<String,Object>();
        if (command.equals("catalog")) {
            if (!args.isEmpty() && "refresh".equals(args.get(0))) {
                if (args.size() == 3 && "--source".equals(args.get(1))) {
                    body.put("source", args.get(2));
                } else if (args.size() == 2 && !args.get(1).startsWith("-")) {
                    body.put("source", args.get(1));
                } else if (args.size() != 1) {
                    throw new IllegalArgumentException("Expected catalog refresh [--source SOURCE]");
                }
                output.println(mapper.writerWithDefaultPrettyPrinter().writeValueAsString(execute("catalog_refresh", directory, body)));
                return;
            }
            if (args.size()!=4 || !"describe".equals(args.get(0)) || !"--input-file".equals(args.get(1))
                    && !"--input-file".equals(args.get(2)))
                throw new IllegalArgumentException("Expected catalog describe DESCRIPTOR --input-file PARQUET or catalog refresh [--source SOURCE]");
            int option = args.indexOf("--input-file");
            body.put("catalog_path",args.get(option==1 ? 3 : 1));
            body.put("input_path",args.get(option+1));
            output.println(mapper.writerWithDefaultPrettyPrinter().writeValueAsString(execute("catalog_describe",directory,body)));
            return;
        }
        String scope = null;
        var it = args.iterator();
        while (it.hasNext()) {
            String arg = it.next();
            if (!arg.startsWith("-") && scope==null) { scope = arg; continue; }
            if (command.equals("subscribe") && arg.equals("--download")) body.put("download",true);
            else if (command.equals("settings") && Set.of("--upload-limit","--download-limit","--discovery","--listen").contains(arg) && it.hasNext()) {
                String value = it.next();
                switch (arg) {
                    case "--upload-limit", "--download-limit" -> body.put(arg.substring(2).replace('-','_'), Integer.valueOf(value));
                    case "--discovery" -> {
                        if (!Set.of("on","off").contains(value)) throw new IllegalArgumentException("--discovery must be on or off");
                        body.put("discovery", "on".equals(value));
                    }
                    case "--listen" -> body.put("listen", value);
                }
            }
            else if (command.equals("subscribe") && Set.of("--at","--timezone","--interval").contains(arg) && it.hasNext()) {
                String value = it.next();
                body.put(arg.substring(2),arg.equals("--interval") ? Integer.valueOf(value) : value);
            }
            else if (arg.equals("--daily-fallback")) body.put("allow_daily_fallback",true);
            else if (arg.equals("--background")) body.put("background",true);
            else if (Set.of("--source","--granularity","--start-date","--end-date","--year","--month").contains(arg)
                    && it.hasNext()) {
                String value = it.next();
                body.put(arg.substring(2).replace('-','_'),
                        arg.equals("--year") || arg.equals("--month") ? Integer.valueOf(value) : value);
            } else throw new IllegalArgumentException("Invalid command option: " + arg);
        }
        if (scope != null) body.put("scope", org.freequantdb.modules.catalog.model.CatalogManifest.validateScope(scope));
        output.println(mapper.writerWithDefaultPrettyPrinter().writeValueAsString(execute(command,directory,body)));
    }

    private Object execute(String command, String dir, Map<String,Object> body) throws IOException, InterruptedException {
        var local = runtime.getObject();
        boolean download = Set.of("download","sync").contains(command);
        if (command.equals("catalog_describe")) {
            if (!body.keySet().equals(Set.of("catalog_path","input_path"))
                    || !(body.get("input_path") instanceof String input) || input.isBlank()
                    || !(body.get("catalog_path") instanceof String descriptor) || descriptor.isBlank())
                throw new IllegalArgumentException("catalog describe requires a catalog-relative path and --input-file");
            var source = java.nio.file.Path.of(input).toRealPath();
            body.put("input_path",source.toString());
            var root = local.open(dir,null);
            var endpoint = root.endpoint();
            if (endpoint != null) return root.exchange(endpoint,"/api/action/catalog_describe",body);
            try (var lock = root.lock()) {
                return asyncOperations.await(authoredPackage.publicationDescribe(Map.of("root",root.path(),"path",descriptor,
                        "source",source.toString(),"creator","FreeQuantDB"))).get("value");
            }
        }
        if (command.equals("settings")) {
            if (!Set.of("upload_limit","download_limit","discovery","listen").containsAll(body.keySet()))
                throw new IllegalArgumentException("Unsupported setting option");
            var root = local.open(dir,null);
            if (body.isEmpty()) return root.settings();
            var endpoint = root.endpoint();
            if (endpoint != null) return root.exchange(endpoint,"/api/action/settings",body);
            try (var lock = root.lock()) { return root.updateSettings(body); }
        }
        if (Set.of("status","tasks").contains(command)) {
            if (!body.isEmpty()) throw new IllegalArgumentException("This command takes no options");
        } else if (command.equals("catalog_refresh")) {
            if (!Set.of("source").containsAll(body.keySet())) throw new IllegalArgumentException("Expected --source");
        } else if (command.equals("aggregate")) {
            if (!Set.of("scope").containsAll(body.keySet())) throw new IllegalArgumentException("Expected aggregate [SCOPE]");
        } else if (command.equals("subscribe")) {
            if (body.containsKey("background")) throw new IllegalArgumentException("Unexpected subscription option");
        } else if (!(download || command.equals("plan")) || body.get("scope")==null || body.containsKey("source")
                || !download && body.containsKey("background")) {
            throw new IllegalArgumentException("Expected plan, download or sync with a scope, or catalog refresh");
        }
        boolean background = Boolean.TRUE.equals(body.remove("background"));
        var root = local.open(dir,null);
        var endpoint = root.endpoint();
        if (command.equals("tasks")) return Map.of("tasks",taskStorage.taskList(root.databaseArgs(Map.of())));
        if (command.equals("status")) {
            if (endpoint!=null) return root.exchange(endpoint,"/api/status",null);
            boolean inUse;
            try (var lock = root.lock()) { inUse = false; }
            catch (org.freequantdb.infrastructure.sqlite.RootFileLock.Busy busy) { inUse = true; }
            var status = new LinkedHashMap<String,Object>();
            status.put("data_dir",root.path());
            status.put("service_running",false);
            status.put("data_root_in_use",inUse);
            // A lock cannot identify the other process or prove whether it is sharing.
            status.put("provider",inUse ? null : false);
            status.put("provider_configured",root.settings().get("auto_seed"));
            return status;
        }
        if (command.equals("aggregate")) {
            if (endpoint != null && body.isEmpty()) {
                return root.exchange(endpoint, "/api/action/overview_refresh", Map.of());
            }
            try (var lock = root.lock()) {
                var rootPath = java.nio.file.Path.of(root.path());
                String targetScope = body.get("scope") instanceof String s && !s.isBlank() ? s : null;
                if (targetScope != null) localPackageAdoption.adoptScope(rootPath, targetScope);
                else localPackageAdoption.adoptAll(rootPath, null);
                var agg = targetScope != null
                        ? localArchiveAggregator.aggregateScope(rootPath, targetScope, null)
                        : localArchiveAggregator.aggregateAll(rootPath, null);
                int cleaned = 0;
                for (var parentEntry : agg.activeParentEntries()) {
                    var res = redundantArchiveCleanup.cleanupCoveredChildren(rootPath, null, parentEntry);
                    cleaned += res.removedTracked() + res.removedOrphans();
                }
                var summary = new LinkedHashMap<>(agg.toSummaryMap());
                summary.put("cleaned_children", cleaned);
                return summary;
            }
        }
        if (endpoint!=null) {
            String action = download ? "sync" : command;
            Map<String,Object> value = root.exchange(endpoint,"/api/action/"+action,body);
            if (download && !background)
                value.putAll(waits.waitFor(root,(List<?>)value.get("task_ids"),300,System.nanoTime()));
            return value;
        }
        if (background) throw new IllegalArgumentException("Start the local worker before requesting a background download");
        if (command.equals("subscribe")) return transfers.getObject().subscribe(root,body);
        if (download) return transfers.getObject().packages(root,body,300);
        try (var lock = root.lock()) {
            if (command.equals("catalog_refresh")) return root.refresh(body.get("source"));
            return asyncOperations.await(packagePlans.catalogPlan(Map.of("root",root.path(),"primary",root.primary(),
                    "body",body,"authorized",List.of()))).get("value");
        }
    }
}
