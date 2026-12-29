package org.freequantdb.modules.subscription.service;

import org.freequantdb.infrastructure.sqlite.WorkerRoot;
import org.freequantdb.modules.jobs.JobScheduler;
import org.freequantdb.modules.catalog.model.CatalogLocation;
import org.freequantdb.modules.catalog.service.CatalogSources;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.download.api.DownloadTaskApi;
import org.freequantdb.modules.planning.service.SubscriptionPackages;
import org.freequantdb.modules.settings.service.RootSettings;
import org.freequantdb.infrastructure.filesystem.LocalFileEvidence;
import org.freequantdb.modules.storage.api.DatasetRegistryApi;
import org.freequantdb.modules.subscription.scheduler.SubscriptionScheduler;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.*;

/** Keep scheduling eligibility and enrollment generations scoped to the explicitly activated worker. */
@Service
@SuppressWarnings("unchecked")
public final class SubscriptionOwner {
    private final DatasetRegistryApi registry;
    private final SubscriptionManagement policy;
    private final SubscriptionScheduler schedule;
    private final JobScheduler jobs;
    private final RootSettings settings;
    private final SubscriptionPackages packages;
    private final DownloadTaskApi tasks;
    private final LocalCatalogFiles catalog;
    private final CatalogSources sources;

    public SubscriptionOwner(DatasetRegistryApi registry, SubscriptionManagement policy, SubscriptionScheduler schedule,
                             JobScheduler jobs, RootSettings settings, SubscriptionPackages packages, DownloadTaskApi tasks,
                             LocalCatalogFiles catalog, CatalogSources sources) {
        this.sources = sources;
        this.registry = registry; this.policy = policy; this.schedule = schedule; this.jobs = jobs;
        this.settings = settings; this.packages = packages; this.tasks = tasks; this.catalog = catalog;
    }

    public record Transfers(List<String> queued, List<String> resume, boolean rescan) {
        public Transfers(List<String> queued, List<String> resume) {
            this(queued, resume, false);
        }
    }

    public Session open(WorkerRoot guard, String scheduler) {
        return new Session(guard, scheduler, () -> null);
    }

    public Session open(WorkerRoot guard, String scheduler, java.util.function.Supplier<String> sessionSupplier) {
        return new Session(guard, scheduler, sessionSupplier == null ? () -> null : sessionSupplier);
    }

    /** Owned by the transfer engine. Never re-open a root by path after the engine has been created. */
    public final class Session implements AutoCloseable {
        final Set<String> queued = new LinkedHashSet<>();
        boolean aggregatedRescan;
        final WorkerRoot guard;
        final Path root;
        final String db, scheduler;
        final java.util.function.Supplier<String> sessionSupplier;
        final Set<String> initial = new LinkedHashSet<>(), resume = new LinkedHashSet<>();
        boolean background, draining;
        long nextTick;
        Double wake = 0.0;

        private Session(WorkerRoot guard, String scheduler, java.util.function.Supplier<String> sessionSupplier) {
            this.guard = guard;
            this.scheduler = scheduler;
            this.sessionSupplier = sessionSupplier;
            root = guard.checked();
            db = root.resolve(".state/state/index.sqlite3").toString();
        }

        @Override public synchronized void close() {
            draining = true;
            queued.clear();
        }

        private void requireOpen() {
            if (draining) throw new IllegalStateException("Subscription session closed");
            guard.checked();
        }

        Map<String,Object> databaseArgs(Map<String,Object> args) {
            var query = new LinkedHashMap<>(args);
            query.put("path",db);
            return query;
        }
        List<Map<String,Object>> rows() { return registry.registrySubscriptions(databaseArgs(Map.of())); }
        Map<String,Object> row(String id) { return (Map<String,Object>)registry.registrySubscription(databaseArgs(Map.of("id",id))); }
        boolean hasWork() { return background && wake != null; }
        void wake() { nextTick = 0; wake = 0.0; }

        public synchronized void activate() {
            requireOpen();
            if (!background) {
                background = true;
                var enabled = policy.enabledIds(rows());
                initial.addAll(enabled); resume.addAll(enabled);
                wake = enabled.isEmpty() ? null : 0.0; nextTick = 0;
            }
        }

        void cancelUnused(Object job) {
            if (job instanceof String id && !id.isEmpty()
                    && !policy.ownsJob(rows(), id))
                jobs.cancel(scheduler, id);
        }

        public synchronized Map<String,Object> remove(String id) {
            requireOpen();
            if (id == null || id.isBlank()) throw new IllegalArgumentException("Subscription id required");
            var old = row(id);
            registry.registrySubscriptionDelete(databaseArgs(Map.of("id",id)));
            if (old != null) cancelUnused(((Map<?,?>)old.get("body")).get("running_job"));
            initial.remove(id); resume.remove(id); wake();
            return Map.of("result",Map.of("removed",id),"work",hasWork());
        }

        public synchronized Map<String,Object> subscribe(Map<String,Object> body, String primary) {
            requireOpen();
            try { return save(body, primary); }
            catch (IOException error) { throw new UncheckedIOException(error); }
        }

        private Map<String,Object> save(Map<String,Object> body, String primary) throws IOException {
            var choice = policy.select(body);
            String id = choice.id();
            if (choice.body().get("source") == null && !"catalog".equals(id)) {
                String owner = catalog.source(guard.checked(), LocalCatalogFiles.indexPath(id));
                if (owner != null) choice.body().put("source", owner);
            }
            var old = row(id);
            var previous = old == null ? Map.of() : (Map<?,?>)old.get("body");
            var decision = policy.configure(choice, previous, background, System.currentTimeMillis()/1000.0);
            var configured = decision.body();
            if (!"catalog".equals(id) && old == null
                    && !catalog.hasIndex(root, id, primary)
                    && !registry.hasScope(db, id)) {
                throw new IllegalArgumentException("Unregistered dataset scope: " + id);
            }
            registry.registrySubscriptionPut(databaseArgs(Map.of("id",id,"body",configured,"next_run",decision.nextRun(),
                    "reset_selection", decision.resetSelection())));
            cancelUnused(previous.get("running_job"));
            if (decision.resume()) resume.add(id);
            wake();
            return Map.of("id",id,"download",configured.get("download"),"next_run",decision.nextRun());
        }

        public synchronized Transfers tick(String fallback) throws IOException {
            requireOpen();
            var resumed = due(fallback);
            boolean rescan = aggregatedRescan;
            aggregatedRescan = false;
            var result = new Transfers(List.copyOf(queued), resumed, rescan);
            queued.clear();
            return result;
        }

        private List<String> due(String fallback) throws IOException {
            long now = System.nanoTime();
            if (now < nextTick) return List.of();
            nextTick = now + 1_000_000_000L;
            guard.checked();
            jobs.tick(scheduler);
            double stamp = System.currentTimeMillis()/1000.0;
            if (!background || wake == null || wake > stamp) return List.of();
            var authorized = new LinkedHashSet<String>();
            if (!resume.isEmpty()) {
                var plan = schedule.resumeWork(db, resume);
                for (var body : plan.downloads()) authorized.addAll(packages.resume(root, body));
                resume.removeAll(plan.resumed());
            }
            var sources = (List<?>)settings.readAt(LocalFileEvidence.checked(root,".state/config.json")).get("sources");
            var plan = schedule.runDue(db, scheduler, initial, sources.isEmpty() ? fallback : (String)sources.get(0), stamp);
            initial.removeAll(plan.started());
            wake = plan.wakeAt();
            return List.copyOf(authorized);
        }

        Object current(String id,Object generation) {
            if (draining) return null;
            var row = row(id);
            if (row == null) return null;
            return policy.current(row, generation);
        }

        public Map<String,Object> runScheduled(String job, Map<String,Object> request) {
            SubscriptionManagement.Checks checked;
            synchronized (this) { checked = check(request); }
            if (checked.count()==0) return Map.of("catalog",Map.of(),"subscriptions",Map.of());
            try {
                // Do not hold the owner lock across network I/O. Recheck generation before each write.
                var snapshot = sources.refresh(guard,request.get("source"),CatalogLocation.defaultSource(),false);
                return enroll(checked,snapshot,job);
            } catch (IOException failure) { throw new UncheckedIOException(failure); }
        }

        private SubscriptionManagement.Checks check(Map<String,Object> request) {
            if (draining) return new SubscriptionManagement.Checks(0, List.of());
            var ids = (Map<String,Object>)request.get("checks");
            var selected = rows().stream().filter(r -> ids.containsKey(r.get("id"))).toList();
            return policy.check(selected, ids, Boolean.TRUE.equals(request.get("download")));
        }

        private Map<String,Object> enroll(SubscriptionManagement.Checks checked, Map<String,Object> snapshot, String job) {
            var outcomes = new LinkedHashMap<String,Object>();
            for (var selection : checked.downloads()) {
                String id = selection.id();
                var body = selection.body();
                Object generation = body.get("generation");
                try {
                    synchronized (this) { if (current(id,generation) == null) continue; }
                    String sessionId = sessionSupplier.get();
                    var chosen = sessionId == null
                            ? packages.select(guard.checked(), body, snapshot)
                            : packages.select(guard.checked(), body, snapshot, sessionId);
                    synchronized (this) {
                        if (current(id,generation) == null) continue;
                        if (!jobs.progress(scheduler, job, (double)selection.offset()
                                        / checked.count(), "queueing subscribed packages"))
                            throw new IllegalArgumentException("Job cancelled; completed immutable files remain");
                        var ids = tasks.subscribe(db,id,chosen.entries(),chosen.observed());
                        outcomes.put(id,Map.of("task_ids",ids));
                        queued.addAll(ids);
                        if (chosen.aggregated()) aggregatedRescan = true;
                    }
                } catch (RuntimeException | IOException failure) { outcomes.put(id,Map.of("error",String.valueOf(failure.getMessage()))); }
            }
            var summary = new LinkedHashMap<String,Object>();
            summary.put("source",snapshot.get("source"));
            summary.put("package_count",((List<?>)snapshot.get("packages")).size());
            for (String key : List.of("added","updated","removed","hidden"))
                summary.put(key,((Collection<?>)snapshot.getOrDefault(key,List.of())).size());
            return Map.of("catalog",summary,"subscriptions",outcomes);
        }
    }
}
