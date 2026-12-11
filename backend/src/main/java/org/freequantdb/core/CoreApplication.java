package org.freequantdb.core;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.freequantdb.core.catalog.CatalogController;
import org.freequantdb.core.gateway.NativeBridge;
import org.freequantdb.core.management.ManagementController;
import org.freequantdb.core.network.easytier.EasyTierCrashReaper;
import org.springframework.boot.Banner;
import org.springframework.context.annotation.Bean;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;

@SpringBootApplication
public class CoreApplication {
    @Bean
    ObjectMapper objectMapper() {
        return JsonMapper.builder()
                .addModule(new JavaTimeModule())
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .build();
    }

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equals(EasyTierCrashReaper.ENTRYPOINT)) {
            System.exit(EasyTierCrashReaper.run(args));
            return;
        }
        var responses = System.out;
        System.setOut(System.err);
        try (var context = new SpringApplicationBuilder(CoreApplication.class)
                .web(WebApplicationType.NONE).bannerMode(Banner.Mode.OFF)
                .logStartupInfo(false).run(args);
             var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            var mapper = context.getBean(ObjectMapper.class);
            var nativeBridge = context.getBean(NativeBridge.class);
            nativeBridge.connect(responses);
            var catalog = context.getBean(CatalogController.class);
            var management = context.getBean(ManagementController.class);
            // Catalog calculations and native scheduling have independent capacity.
            var reads = Executors.newSingleThreadExecutor();
            var decisions = Executors.newFixedThreadPool(2);
            try {
                String line;
                while ((line = input.readLine()) != null) {
                    if (line.startsWith("!")) {
                        nativeBridge.complete(line);
                        continue;
                    }
                    var message = line;
                    var workers = message.startsWith("-") ? reads : decisions;
                    workers.execute(() -> respond(message, mapper, catalog, management, responses));
                }
            } finally {
                nativeBridge.disconnect();
                reads.shutdown();
                decisions.shutdown();
                if (!reads.awaitTermination(15, TimeUnit.SECONDS)) reads.shutdownNow();
                if (!decisions.awaitTermination(15, TimeUnit.SECONDS)) decisions.shutdownNow();
            }
        }
    }

    private static void respond(String message, ObjectMapper mapper, CatalogController catalog,
                                ManagementController management, PrintStream responses) {
        int separator = message.indexOf('\t');
        String id = separator < 0 ? "" : message.substring(0, separator + 1);
        Object response;
        try {
            CoreRequest request = mapper.readValue(message.substring(separator + 1), CoreRequest.class);
            Object result = request instanceof ManagementController.Request command
                    ? management.handle(command) : catalog.handle((CatalogController.Request) request);
            response = Collections.singletonMap("result", result);
        } catch (IllegalArgumentException e) {
            response = Map.of("error", String.valueOf(e.getMessage()));
        } catch (Exception e) {
            System.err.println("Core request failed: " + e.getClass().getSimpleName());
            response = Map.of("error", "工作台处理请求失败。");
        }
        try {
            var bytes = mapper.writeValueAsBytes(response);
            synchronized (responses) {
                responses.print(id);
                responses.write(bytes);
                responses.write('\n');
                responses.flush();
            }
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
