package org.freequantdb.modules.easytier.service;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.freequantdb.modules.easytier.service.LinuxNamespaceCommands.startIo;
import static org.freequantdb.modules.easytier.service.LinuxNamespaceCommands.terminate;

/** Read the unprivileged worker's private listener proof and stream authorized peer deltas. */
final class EasyTierBtWorkerPipe {
    final Process process;
    private final ObjectMapper mapper;
    final int gid;
    private final BufferedReader stdout;
    private final ArrayBlockingQueue<String> lines = new ArrayBlockingQueue<>(128);
    private volatile FutureTask<Void> workerOutput;
    private volatile boolean streamFailed;
    String ip;
    int port;
    int listenerPid;
    String armedCore;

    EasyTierBtWorkerPipe(Process process, int gid, ObjectMapper mapper) {
        this.mapper = mapper;
        this.process = process;
        this.gid = gid;
        stdout = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8));
    }

    void ready() throws IOException, InterruptedException {
        var readiness = new FutureTask<>(() -> line(stdout));
        startIo(readiness);
        try {
            String announcement = readiness.get(45, TimeUnit.SECONDS);
            if (announcement == null) throw new IOException("BT worker did not bind its EasyTier listener");
            var endpoint = mapper.readTree(announcement);
            if (!endpoint.path("ip").isTextual() || !endpoint.path("port").isInt() || !endpoint.path("listener_pid").isInt()) {
                throw new IOException("Invalid BT listener announcement");
            }
            ip = endpoint.path("ip").textValue();
            port = EasyTierProcess.port(endpoint.path("port").intValue());
            listenerPid = endpoint.path("listener_pid").intValue();
        } catch (ExecutionException | TimeoutException error) {
            throw new IOException("BT worker did not bind its EasyTier listener", error);
        }
        workerOutput = new FutureTask<>(() -> {
            try {
                for (String entry; (entry = line(stdout)) != null;) {
                    if (!lines.offer(entry)) {
                        lines.poll();
                        lines.offer(entry);
                    }
                }
            } catch (IOException failure) {
                streamFailed = true;
            }
            return null;
        });
        startIo(workerOutput);
    }

    List<String> events() {
        var reports = new ArrayList<String>();
        lines.drainTo(reports);
        return reports;
    }

    boolean hasWork() {
        return !streamFailed && (process.isAlive() || (workerOutput != null && !workerOutput.isDone()));
    }

    boolean ownsListener() {
        if (streamFailed || !process.isAlive()) return false;
        return process.pid() == listenerPid || ProcessHandle.of(listenerPid)
                .flatMap(ProcessHandle::parent)
                .filter(parent -> parent.pid() == process.pid()).isPresent();
    }

    void authorize(Object peer) throws IOException {
        var pipe = process.getOutputStream();
        pipe.write(mapper.writeValueAsBytes(peer));
        pipe.write('\n');
        pipe.flush();
    }

    void send(Object event) throws IOException, InterruptedException {
        var pending = new FutureTask<Void>(() -> {
            authorize(event);
            return null;
        });
        startIo(pending);
        try {
            pending.get(3, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException unavailable) {
            throw new IOException("BT worker did not accept an authorized peer change", unavailable);
        }
    }

    void close() throws IOException, InterruptedException {
        try {
            process.getOutputStream().close();
            if (!process.waitFor(30, TimeUnit.SECONDS)) terminate(process, 12);
        } finally {
            if (process.isAlive()) process.destroyForcibly();
            stdout.close();
        }
    }

    private static String line(BufferedReader input) throws IOException {
        var text = new StringBuilder();
        for (int next; (next = input.read()) != -1;) {
            if (next == '\n') return text.toString();
            if (text.length() >= 65536) throw new IOException("BT worker event exceeds the line limit");
            text.append((char) next);
        }
        return text.length() == 0 ? null : text.toString();
    }
}
