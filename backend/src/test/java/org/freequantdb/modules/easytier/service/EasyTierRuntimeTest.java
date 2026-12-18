package org.freequantdb.modules.easytier.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import static org.junit.jupiter.api.Assertions.*;

class EasyTierRuntimeTest {
    private static final String WINDOWS = "easytier-windows-x86_64";
    private static final String LINUX = "easytier-linux-aarch64";
    private static final Map<String, byte[]> DLLS = Map.of("Packet.dll", bytes("synthetic DLL"),
            "easytier-core.exe", bytes("synthetic core"), "easytier-cli.exe", bytes("synthetic cli"));

    @TempDir Path cache;

    @Test void verifiesRepairsAndOnlyInstallsTheAllowlist() throws Exception {
        byte[] archive = zip(WINDOWS, DLLS);
        var asset = asset(archive, DLLS);
        var count = new AtomicInteger();
        EasyTierRuntime.ArchiveSource download = () -> {
            count.incrementAndGet();
            return new ByteArrayInputStream(archive);
        };
        Path installed = EasyTierRuntime.install(cache, WINDOWS, asset, download, false, 10000);
        assertEquals(installed, EasyTierRuntime.install(cache, WINDOWS, asset, download, false, 10000));
        assertEquals(1, count.get());
        try (var contents = Files.list(installed)) {
            assertEquals(DLLS.keySet(), contents.map(path -> path.getFileName().toString()).collect(java.util.stream.Collectors.toSet()));
        }
        Path core = installed.resolve("easytier-core.exe");
        Files.writeString(core, "corrupted");
        EasyTierRuntime.install(cache, WINDOWS, asset, download, false, 10000);
        assertArrayEquals(DLLS.get("easytier-core.exe"), Files.readAllBytes(core));
        assertEquals(2, count.get());
    }

    @Test void retriesAnInterruptedArchiveAndRejectsInvalidOrOversizedArchives() throws Exception {
        byte[] archive = zip(WINDOWS, DLLS);
        var asset = asset(archive, DLLS);
        var attempts = new AtomicInteger();
        var broken = new InputStream() {
            private int read;
            @Override public int read() throws IOException {
                if (read == 4) throw new IOException("synthetic connection reset");
                return archive[read++] & 255;
            }
        };
        EasyTierRuntime.install(cache.resolve("retry"), WINDOWS, asset,
                () -> attempts.incrementAndGet() == 1 ? broken : new ByteArrayInputStream(archive), false, 10000);
        assertEquals(2, attempts.get());

        Path rejected = cache.resolve("rejected");
        assertTrue(assertThrows(IllegalArgumentException.class, () -> EasyTierRuntime.install(rejected, WINDOWS,
                asset, () -> new ByteArrayInputStream(archive), false, 4)).getMessage().contains("exceeds the download limit"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> EasyTierRuntime.install(rejected, WINDOWS,
                asset, () -> new ByteArrayInputStream(bytes("tampered")), false, 10000)).getMessage().contains("SHA-256 verification failed"));
        assertFalse(Files.exists(rejected.resolve(asset.directory())));
    }

    @Test @EnabledOnOs(OS.LINUX)
    void makesLinuxArmExecutablesOwnerOnly() throws Exception {
        var files = Map.of("easytier-core", bytes("synthetic core"), "easytier-cli", bytes("synthetic cli"));
        byte[] archive = zip(LINUX, files);
        Path installed = EasyTierRuntime.install(cache, LINUX, asset(archive, files),
                () -> new ByteArrayInputStream(archive), true, 10000);
        for (var file : files.entrySet()) {
            Path destination = installed.resolve(file.getKey());
            assertArrayEquals(file.getValue(), Files.readAllBytes(destination));
            assertEquals(java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"), Files.getPosixFilePermissions(destination));
        }
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] zip(String name, Map<String, byte[]> files) throws IOException {
        var buffer = new ByteArrayOutputStream();
        try (var zip = new ZipOutputStream(buffer)) {
            for (var file : files.entrySet()) {
                zip.putNextEntry(new ZipEntry(name + "/" + file.getKey()));
                zip.write(file.getValue());
                zip.closeEntry();
            }
            zip.putNextEntry(new ZipEntry("../SYNTHETIC-ignored"));
            zip.write(bytes("ignored"));
        }
        return buffer.toByteArray();
    }

    private static EasyTierRuntime.Asset asset(byte[] archive, Map<String, byte[]> files) throws Exception {
        var index = new java.util.LinkedHashMap<String, String>();
        var digest = MessageDigest.getInstance("SHA-256");
        files.forEach((name, bytes) -> index.put(name, HexFormat.of().formatHex(digest.digest(bytes))));
        return new EasyTierRuntime.Asset("vSYNTHETIC", HexFormat.of().formatHex(digest.digest(archive)), index);
    }
}
