package org.freequantdb;

import org.freequantdb.interfaces.sdk.PublicationBridge;
import org.freequantdb.infrastructure.filesystem.DesktopFolders;
import org.freequantdb.modules.catalog.model.CatalogRequest;
import org.freequantdb.interfaces.sdk.ManagementController;
import org.freequantdb.modules.catalog.controller.CatalogController;
import org.freequantdb.modules.easytier.service.EasyTierCrashReaper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.boot.Banner;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;

@SpringBootApplication(scanBasePackages = "org.freequantdb")
public class CoreApplication {

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equals(EasyTierCrashReaper.ENTRYPOINT)) {
            System.exit(EasyTierCrashReaper.run(args));
            return;
        }
        if (args.length > 0 && args[0].equals("concatenate")) {
            runStandaloneConcatenate(args);
            return;
        }
        var responses = System.out;
        System.setOut(System.err);
        try (var context = new SpringApplicationBuilder(CoreApplication.class)
                .headless(args.length == 0 || !"service".equals(args[0]) || !DesktopFolders.available())
                .registerShutdownHook(args.length == 0 || !java.util.Set.of("provider","service").contains(args[0]))
                .web(WebApplicationType.NONE).bannerMode(Banner.Mode.OFF)
                .logStartupInfo(false).run(args);
             var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            var mapper = context.getBean(ObjectMapper.class);
            if (args.length >= 1 && args[0].equals("worker")) {
                context.getBean(org.freequantdb.runtime.DataLocalWorker.class).run(args, input, responses);
                return;
            }
            if (args.length == 2 && args[0].equals("overlay-worker")) {
                context.getBean(org.freequantdb.runtime.ResidentService.class).overlay(args[1],input,responses);
                return;
            }
            if (args.length > 0 && java.util.Set.of("provider","service").contains(args[0])) {
                context.getBean(org.freequantdb.runtime.ResidentService.class).run(args,responses);
                return;
            }
            if (args.length > 0 && !args[0].equals("mcp")) {
                context.getBean(org.freequantdb.interfaces.cli.TransferCli.class).run(args,responses);
                return;
            }
            if (args.length > 0) {
                context.getBean(org.freequantdb.interfaces.mcp.McpServer.class).serve(args, input, responses);
                return;
            }
            var publicationBridge = context.getBean(PublicationBridge.class);
            publicationBridge.connect(responses);
            var catalog = context.getBean(CatalogController.class);
            var management = context.getBean(ManagementController.class);
            // Catalog calculations and native scheduling have independent capacity.
            var reads = Executors.newSingleThreadExecutor();
            var decisions = Executors.newFixedThreadPool(2);
            try {
                String line;
                while ((line = input.readLine()) != null) {
                    if (line.startsWith("!")) {
                        publicationBridge.complete(line);
                        continue;
                    }
                    var message = line;
                    var workers = message.startsWith("-") ? reads : decisions;
                    workers.execute(() -> respond(message, mapper, catalog, management, responses));
                }
            } finally {
                publicationBridge.disconnect();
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
        Object result;
        try {
            var request = mapper.readTree(message.substring(separator + 1));
            if ("management".equals(request.path("kind").asText())) {
                ((com.fasterxml.jackson.databind.node.ObjectNode) request).remove("kind");
                result = management.handle(mapper.treeToValue(request, ManagementController.Request.class));
            } else {
                result = catalog.handle(mapper.treeToValue(request, CatalogRequest.class));
            }
        } catch (Exception e) {
            writeResponse(id, response(null, e), mapper, responses);
            return;
        }
        if (result instanceof CompletionStage<?> pending) {
            pending.whenComplete((value, error) -> writeResponse(id, response(value, error), mapper, responses));
        } else {
            writeResponse(id, response(result, null), mapper, responses);
        }
    }

    private static Map<String, Object> response(Object result, Throwable error) {
        if (error == null) return Collections.singletonMap("result", result);
        if (error instanceof CompletionException && error.getCause() != null) error = error.getCause();
        if (error instanceof IllegalArgumentException || error instanceof org.freequantdb.common.StorageException) return Map.of("error", String.valueOf(error.getMessage()));
        System.err.println("Core request failed: " + error.getClass().getSimpleName());
        return Map.of("error", "工作台处理请求失败。");
    }

    private static void writeResponse(String id, Object response, ObjectMapper mapper, PrintStream responses) {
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

    /** Zero-Spring standalone lossless Parquet RowGroup concatenator for CLI and fqdb-data-support. */
    private static void runStandaloneConcatenate(String[] args) throws IOException {
        if (args.length < 3) {
            System.err.println("Usage: fqdb concatenate OUTPUT_PARQUET INPUT_PARQUET [INPUT_PARQUET ...]");
            System.exit(2);
            return;
        }
        var output = java.nio.file.Path.of(args[1]).toAbsolutePath().normalize();
        var inputs = new java.util.ArrayList<java.nio.file.Path>(args.length - 2);
        for (int i = 2; i < args.length; i++) {
            inputs.add(java.nio.file.Path.of(args[i]).toAbsolutePath().normalize());
        }
        var result = org.freequantdb.infrastructure.parquet.ParquetConcatenator.concatenate(inputs, output);
        var payload = new java.util.LinkedHashMap<String, Object>();
        payload.put("output", output.toString());
        payload.put("rows", result.rows());
        payload.put("row_groups", result.rowGroups());
        payload.put("size_bytes", result.sizeBytes());
        payload.put("sha256", result.sha256());
        System.out.println(new ObjectMapper().writerWithDefaultPrettyPrinter().writeValueAsString(payload));
    }
}
