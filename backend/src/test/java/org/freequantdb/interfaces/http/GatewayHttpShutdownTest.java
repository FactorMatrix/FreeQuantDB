package org.freequantdb.interfaces.http;

import org.freequantdb.modules.catalog.service.CalendarCatalog;
import org.freequantdb.security.GatewayLeases;
import org.freequantdb.security.GatewayPolicy;
import org.freequantdb.security.RequestAdmission;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.ConnectException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

class GatewayHttpShutdownTest {
    @TempDir Path root;

    @Test
    void disconnectedEnterReturnsRetryable503AndStopClosesListener() throws Exception {
        var json = new ObjectMapper();
        var gateway = new GatewayHttp(json, new GatewayPolicy(), mock(CalendarCatalog.class),
                new GatewayLeases(json), new RequestAdmission(), new org.springframework.beans.factory.support.StaticListableBeanFactory()
                .getBeanProvider(org.freequantdb.runtime.LocalRuntime.class));
        int port = gateway.listen(root, "synthetic", 0, false, "SYNTHETIC-shutdown-test");
        var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/action/plan"))
                .header("Authorization", "Bearer SYNTHETIC-shutdown-test")
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{}"))
                .build();
        try {
            HttpResponse<String> reply = client.send(request, HttpResponse.BodyHandlers.ofString());
            assertEquals(503, reply.statusCode());
            assertEquals(Map.of("error", "worker_stopping", "retryable", true), json.readValue(reply.body(), Map.class));

            gateway.destroy();
            assertThrows(ConnectException.class, () -> client.send(request, HttpResponse.BodyHandlers.ofString()));
        } finally {
            gateway.destroy();
        }
    }
}
