package org.freequantdb.modules.planning.service;

import org.freequantdb.modules.catalog.service.PackageCatalog;

import java.io.IOException;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/** Share a catalog observation between the dashboard and its package pages. */
final class WorkbenchScopeCache {
    record Scope(Map<String,Object> index, List<Map<String,Object>> packages, PackageCatalog catalog) {
        Scope(Map<String,Object> index, List<Map<String,Object>> packages) {
            this(index, packages, new PackageCatalog(index, packages));
        }
    }
    @FunctionalInterface interface Loader { Scope read() throws IOException; }
    private record Cached(Scope value, long until) {}
    private final Map<String,Cached> scopes = new LinkedHashMap<>(16, .75f, true);
    private final Map<String,CompletableFuture<Scope>> loading = new HashMap<>();
    private long generation;

    synchronized long generation() { return generation; }
    synchronized void invalidate() { generation++; scopes.clear(); loading.clear(); }
    synchronized void publish(long version, Map<String,Scope> items) {
        if (version != generation) return;
        scopes.clear();
        items.forEach(this::save);
    }
    private void save(String name, Scope item) {
        scopes.put(name, new Cached(item, System.nanoTime() + Duration.ofMinutes(5).toNanos()));
        if (scopes.size() > 32) scopes.remove(scopes.keySet().iterator().next());
    }

    Scope read(String name, Loader loader) throws IOException {
        while (true) {
            CompletableFuture<Scope> flight;
            boolean owner;
            long version;
            synchronized (this) {
                var item = scopes.get(name);
                if (item != null && item.until > System.nanoTime()) return item.value;
                version = generation;
                owner = !loading.containsKey(name);
                flight = loading.computeIfAbsent(name, unused -> new CompletableFuture<>());
            }
            if (owner) {
                try {
                    var value = loader.read();
                    synchronized (this) {
                        if (version == generation && !scopes.containsKey(name)) save(name, value);
                        else if (version == generation && scopes.get(name).until <= System.nanoTime()) save(name, value);
                        flight.complete(version == generation ? scopes.get(name).value : null);
                    }
                } catch (Throwable error) { flight.completeExceptionally(error); }
                finally { synchronized (this) { loading.remove(name, flight); } }
            }
            try {
                Scope result = flight.get();
                if (result != null) return result;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt(); throw new IOException("Catalog observation interrupted", e);
            } catch (ExecutionException e) {
                if (e.getCause() instanceof IOException io) throw io;
                if (e.getCause() instanceof RuntimeException re) throw re;
                if (e.getCause() instanceof Error fatal) throw fatal;
                throw new IOException(e.getCause());
            }
        }
    }
}
