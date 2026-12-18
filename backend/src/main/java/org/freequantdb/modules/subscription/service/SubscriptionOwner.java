package org.freequantdb.modules.subscription.service;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.interfaces.sdk.JobScheduler;
import org.freequantdb.interfaces.sdk.ManagementDomain;
import org.freequantdb.modules.catalog.model.CatalogLocation;
import org.freequantdb.modules.catalog.service.CatalogSources;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.download.repository.TaskStorage;
import org.freequantdb.modules.query.service.SubscriptionPackages;
import org.freequantdb.modules.settings.service.RootSettings;
import org.freequantdb.modules.storage.model.LocalFileEvidence;
import org.freequantdb.modules.storage.repository.RegistryStorage;
import org.freequantdb.modules.subscription.scheduler.SubscriptionScheduler;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/** Keep scheduling eligibility and enrollment generations scoped to the explicitly activated worker. */
@Service
@SuppressWarnings("unchecked")
public final class SubscriptionOwner implements ManagementDomain {
    private final RegistryStorage registry;
    private final SubscriptionManagement policy;
    private final SubscriptionScheduler schedule;
    private final JobScheduler jobs;
    private final RootSettings settings;
    private final SubscriptionPackages packages;
    private final TaskStorage tasks;
    private final LocalCatalogFiles catalog;
    private final AsyncOperations io;
    private final CatalogSources sources;
    private final Map<String,Owner> owners = new ConcurrentHashMap<>();

    public SubscriptionOwner(RegistryStorage registry, SubscriptionManagement policy, SubscriptionScheduler schedule,
                             JobScheduler jobs, RootSettings settings, SubscriptionPackages packages, TaskStorage tasks,
                             LocalCatalogFiles catalog, AsyncOperations io, CatalogSources sources) {
        this.sources = sources;
        this.registry = registry; this.policy = policy; this.schedule = schedule; this.jobs = jobs;
        this.settings = settings; this.packages = packages; this.tasks = tasks; this.catalog = catalog; this.io = io;
    }

    @Override public Set<String> operations() {
        return Set.of("subscriptions.owner_activate","subscriptions.owner_subscribe","subscriptions.owner_unsubscribe",
                "subscriptions.owner_tick","subscriptions.owner_current","subscriptions.owner_run",
                "subscriptions.owner_drain","subscriptions.owner_close");
    }

    @Override public Object handle(String operation, Map<String,Object> args) {
        String id = (String)args.get("scheduler");
        if (operation.equals("subscriptions.owner_close")) {
            var retired = owners.remove(id);
            if (retired != null) { synchronized (retired) { retired.draining = true; } }
            return true;
        }
        Owner owner = owners.computeIfAbsent(id,k -> new Owner(k,args));
        if (operation.equals("subscriptions.owner_run"))
            return io.submit(() -> owner.run((Map<String,Object>)args.get("request"),null));
        synchronized (owner) {
            try {
                return switch (operation) {
                    case "subscriptions.owner_activate" -> owner.activate();
                    case "subscriptions.owner_subscribe" -> owner.subscribe((Map<String,Object>)args.get("body"),(String)args.get("primary"));
                    case "subscriptions.owner_unsubscribe" -> owner.remove((String)args.get("id"));
                    case "subscriptions.owner_tick" -> {
                        var state = new LinkedHashMap<>(owner.tick(Boolean.TRUE.equals(args.get("manual_provider")),
                                (String)args.get("default_source")));
                        state.put("queued",owner.draining ? List.of() : List.copyOf(owner.queued));
                        owner.queued.clear();
                        yield state;
                    }
                    case "subscriptions.owner_current" -> owner.current((String)args.get("id"),args.get("generation"));
                    case "subscriptions.owner_drain" -> { owner.draining = true; yield true; }
                    default -> throw new IllegalArgumentException("Unknown subscription owner action");
                };
            } catch (IOException error) { throw new UncheckedIOException(error); }
        }
    }

    public Map<String,Object> runScheduled(String scheduler, String job, Map<String,Object> request) {
        var owner = owners.get(scheduler);
        if (owner == null) throw new IllegalStateException("Subscription owner has closed");
        return (Map<String,Object>)owner.run(request, job).get("result");
    }

    private final class Owner {
        final Set<String> queued = new LinkedHashSet<>();
        final WorkerRoot guard;
        final Path root;
        final String db, scheduler;
        final Set<String> initial = new LinkedHashSet<>(), resume = new LinkedHashSet<>();
        boolean background, draining;
        long nextTick;
        Double wake = 0.0;

        Owner(String scheduler, Map<String,Object> args) {
            this.scheduler = scheduler;
            root = Path.of((String)args.get("root")).toAbsolutePath().normalize();
            guard = new WorkerRoot(root);
            db = root.resolve(".state/state/index.sqlite3").toString();
        }

        Object registry(String op, Map<String,Object> args) {
            var query = new LinkedHashMap<>(args);
            query.put("path",db);
            return registry.handle("registry."+op,query);
        }
        List<Map<String,Object>> rows() { return (List<Map<String,Object>>)registry("subscriptions",Map.of()); }
        Map<String,Object> row(String id) { return (Map<String,Object>)registry("subscription",Map.of("id",id)); }
        boolean hasWork() { return background && wake != null; }
        void wake() { nextTick = 0; wake = 0.0; }

        boolean activate() {
            guard.checked();
            draining = false;
            if (!background) {
                background = true;
                var enabled = (Collection<String>)policy.handle("subscriptions.enabled",Map.of("rows",rows()));
                initial.addAll(enabled); resume.addAll(enabled);
                wake = enabled.isEmpty() ? null : 0.0; nextTick = 0;
            }
            return hasWork();
        }

        void cancelUnused(Object job) {
            if (job instanceof String id && !id.isEmpty()
                    && !Boolean.TRUE.equals(policy.handle("subscriptions.owner_of_job",Map.of("rows",rows(),"job_id",id))))
                jobs.handle("jobs.scheduler_set",Map.of("scheduler",scheduler,"id",id,"values",Map.of("status","cancelled")));
        }

        Map<String,Object> remove(String id) {
            guard.checked();
            var old = row(id);
            registry("subscription_delete",Map.of("id",id));
            if (old != null) cancelUnused(((Map<?,?>)old.get("body")).get("running_job"));
            initial.remove(id); resume.remove(id); wake();
            return Map.of("result",Map.of("removed",id),"work",hasWork());
        }

        Map<String,Object> subscribe(Map<String,Object> body,String primary) throws IOException {
            guard.checked();
            var choice = (Map<String,Object>)policy.handle("subscriptions.select",Map.of("options",body));
            if (choice.get("lookup_frequency") instanceof String dataset) {
                var resolved = catalog.queryIndex(root,primary,Map.of("dataset",dataset));
                var complete = new HashMap<>((Map<String,Object>)choice.get("body"));
                complete.put("frequency",resolved.get("frequency"));
                choice = (Map<String,Object>)policy.handle("subscriptions.select",Map.of("options",complete));
            }
            String id = (String)choice.get("id");
            var old = row(id);
            var previous = old == null ? Map.of() : (Map<?,?>)old.get("body");
            var decision = (Map<String,Object>)policy.handle("subscriptions.configure",Map.of("body",choice.get("body"),
                    "previous",previous,"background",background,"timestamp",System.currentTimeMillis()/1000.0));
            var configured = (Map<String,Object>)decision.get("body");
            if (configured.get("dataset") instanceof String dataset) {
                var schema = (Map<?,?>)registry("dataset",Map.of("id",dataset));
                var args = new HashMap<String,Object>();
                args.put("dataset",dataset); args.put("frequency",configured.get("frequency")); args.put("registered",schema != null);
                args.put("frequencies",schema == null ? List.of() : schema.get("frequencies"));
                var target = (Map<?,?>)policy.handle("subscriptions.registry",args);
                if (Boolean.TRUE.equals(target.get("lookup"))) {
                    args.put("found",old != null || catalog.hasIndex(root,id,primary)); policy.handle("subscriptions.registry",args);
                }
            }
            registry("subscription_put",Map.of("id",id,"body",configured,"next_run",decision.get("next_run"),
                    "reset_selection",decision.get("reset_selection")));
            cancelUnused(previous.get("running_job"));
            if (Boolean.TRUE.equals(decision.get("resume"))) resume.add(id);
            wake();
            return Map.of("work",hasWork(),"result",Map.of("id",id,"download",configured.get("download"),"next_run",decision.get("next_run")));
        }

        Map<String,Object> tick(boolean manual,String fallback) throws IOException {
            long now = System.nanoTime();
            if (now < nextTick) return Map.of("work",hasWork(),"resume",List.of());
            nextTick = now + 1_000_000_000L;
            guard.checked();
            jobs.handle("jobs.scheduler_tick",Map.of("scheduler",scheduler));
            double stamp = System.currentTimeMillis()/1000.0;
            var allowed = policy.handle("subscriptions.schedule_allowed",Map.of("background",background,"manual_provider",manual,
                    "draining",draining,"due",wake != null && wake <= stamp));
            if (!Boolean.TRUE.equals(allowed)) return Map.of("work",hasWork(),"resume",List.of());
            var args = new HashMap<String,Object>();
            args.put("path",db); args.put("scheduler",scheduler);
            var authorized = new LinkedHashSet<String>();
            if (!resume.isEmpty()) {
                args.put("pending",List.copyOf(resume));
                var plan = (Map<?,?>)schedule.handle("subscriptions.resume_work",args);
                for (var body : (List<Map<String,Object>>)plan.get("downloads")) authorized.addAll(packages.resume(root,body));
                resume.removeAll((Collection<?>)plan.get("resumed"));
            }
            var sources = (List<?>)settings.readAt(LocalFileEvidence.checked(root,".state/config.json")).get("sources");
            args.put("default_source",sources.isEmpty() ? fallback : sources.get(0));
            args.put("initial_checks",List.copyOf(initial)); args.put("timestamp",stamp); args.put("background",background);
            var plan = (Map<?,?>)schedule.handle("subscriptions.run_due",args);
            initial.removeAll((Collection<?>)plan.get("started"));
            wake = plan.get("wake_at") instanceof Number due ? due.doubleValue() : null;
            return Map.of("work",hasWork(),"resume",List.copyOf(authorized));
        }

        Object current(String id,Object generation) {
            if (draining) return null;
            var row = row(id);
            if (row == null) return null;
            var args = new HashMap<String,Object>(); args.put("row",row); args.put("generation",generation);
            return policy.handle("subscriptions.current",args);
        }

        Map<String,Object> run(Map<String,Object> request, String job) {
            Map<String,Object> checked;
            synchronized (this) { checked = check(request); }
            if (((Number)checked.get("count")).intValue()==0) return Map.of("authorized",List.of(),
                    "result",Map.of("catalog",Map.of(),"subscriptions",Map.of()));
            try {
                // Do not hold the owner lock across network I/O. Recheck generation before each write.
                var snapshot = sources.refresh(guard,request.get("source"),CatalogLocation.defaultSource(),false);
                return enroll(checked,snapshot,job);
            } catch (IOException failure) { throw new UncheckedIOException(failure); }
        }

        private Map<String,Object> check(Map<String,Object> request) {
            if (draining) return Map.of("count",0,"downloads",List.of());
            var ids = (Map<String,Object>)request.get("checks");
            var selected = rows().stream().filter(r -> ids.containsKey(r.get("id"))).toList();
            return (Map<String,Object>)policy.handle("subscriptions.check",Map.of("rows",selected,"generations",ids,
                    "download",request.get("download")));
        }

        private Map<String,Object> enroll(Map<String,Object> checked, Map<String,Object> snapshot, String job) {
            var outcomes = new LinkedHashMap<String,Object>();
            var authorized = new LinkedHashSet<String>();
            for (var selection : (List<Map<String,Object>>)checked.get("downloads")) {
                String id = (String)selection.get("id");
                var body = (Map<String,Object>)selection.get("body");
                Object generation = body.get("generation");
                try {
                    synchronized (this) { if (current(id,generation) == null) continue; }
                    var chosen = packages.select(guard.checked(),body,snapshot);
                    synchronized (this) {
                        if (current(id,generation) == null) continue;
                        if (job != null && !Boolean.TRUE.equals(jobs.handle("jobs.scheduler_set",
                                Map.of("scheduler",scheduler,"id",job,"values",Map.of("progress",((Number)selection.get("offset")).doubleValue()
                                        / ((Number)checked.get("count")).intValue(),"detail","queueing subscribed packages")))))
                            throw new IllegalArgumentException("Job cancelled; completed immutable files remain");
                        var submit = new HashMap<String,Object>();
                        submit.put("path",db); submit.put("subscription_id",id); submit.putAll(chosen);
                        var ids = (List<String>)tasks.handle("storage.task_subscribe",submit);
                        outcomes.put(id,Map.of("task_ids",ids)); authorized.addAll(ids);
                        if (job != null) queued.addAll(ids);
                    }
                } catch (RuntimeException | IOException failure) { outcomes.put(id,Map.of("error",String.valueOf(failure.getMessage()))); }
            }
            var summary = new LinkedHashMap<String,Object>();
            summary.put("source",snapshot.get("source"));
            summary.put("package_count",((List<?>)snapshot.get("packages")).size());
            for (String key : List.of("added","updated","removed","hidden"))
                summary.put(key,((Collection<?>)snapshot.getOrDefault(key,List.of())).size());
            return Map.of("authorized",List.copyOf(authorized),"result",Map.of("catalog",summary,"subscriptions",outcomes));
        }
    }
}
