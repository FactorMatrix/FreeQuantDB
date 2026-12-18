package org.freequantdb.modules.subscription.service;

import org.freequantdb.common.jobs.AsyncOperations;
import org.freequantdb.interfaces.sdk.JobScheduler;
import org.freequantdb.modules.catalog.service.LocalCatalogFiles;
import org.freequantdb.modules.download.repository.TaskStorage;
import org.freequantdb.modules.query.service.SubscriptionPackages;
import org.freequantdb.modules.settings.service.RootSettings;
import org.freequantdb.modules.storage.repository.RegistryStorage;
import org.freequantdb.modules.subscription.scheduler.SubscriptionScheduler;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SubscriptionOwnerTest {
    @TempDir Path root;

    @Test
    void removingSubscriptionWhileJavaSelectsPackagesCannotAuthorizeDownloads() throws Exception {
        for (var dir : List.of(".state/state", "catalog", "data")) Files.createDirectories(root.resolve(dir));
        Files.writeString(root.resolve(".state/root-id.json"), "{}");
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var registry = mock(RegistryStorage.class);
        var tasks = mock(TaskStorage.class);
        var selection = mock(SubscriptionPackages.class);
        var io = mock(AsyncOperations.class);
        when(io.submit(any())).thenAnswer(call -> ((Supplier<?>)call.getArgument(0)).get());
        var sources = mock(org.freequantdb.modules.catalog.service.CatalogSources.class);
        when(sources.refresh(any(),eq("synthetic"),anyString(),eq(false)))
                .thenReturn(Map.of("source","synthetic","packages",List.of()));
        var service = new SubscriptionOwner(registry, new SubscriptionManagement(), mock(SubscriptionScheduler.class),
                mock(JobScheduler.class), mock(RootSettings.class), selection, tasks, mock(LocalCatalogFiles.class), io, sources);
        var body = Map.of("generation", 7, "enabled", true, "download", true, "dataset", "cn/stock/base");
        String id = "cn/stock/base/1d";
        var record = new AtomicReference<Map<String,Object>>(Map.of("id", id, "body", body));
        when(registry.handle(eq("registry.subscriptions"),anyMap())).thenReturn(List.of(record.get()));
        when(registry.handle(eq("registry.subscription"), anyMap())).thenAnswer(call -> record.get());
        when(registry.handle(eq("registry.subscription_delete"), anyMap())).thenAnswer(call -> record.getAndSet(null));
        when(selection.select(any(), anyMap(), anyMap())).thenAnswer(call -> {
            entered.countDown();
            assertTrue(release.await(10, TimeUnit.SECONDS));
            return Map.of("entries", List.of(), "observed", Map.of("fixture", "fixture"));
        });
        var pool = Executors.newSingleThreadExecutor();
        try {
            var pending = pool.submit(() -> service.handle("subscriptions.owner_run", Map.of("scheduler", "owner",
                    "root", root.toString(), "request",Map.of("source","synthetic","checks",Map.of(id,7),"download",true))));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            service.handle("subscriptions.owner_unsubscribe", Map.of("scheduler", "owner", "root", root.toString(), "id", id));
            release.countDown();
            var result = (Map<?,?>) pending.get(5, TimeUnit.SECONDS);
            assertEquals(List.of(), result.get("authorized"));
            verifyNoInteractions(tasks);
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }
}
