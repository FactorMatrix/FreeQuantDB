package org.freequantdb.modules.easytier.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;

class EasyTierProcessTest {
    @Test @EnabledOnOs(OS.LINUX)
    void rejectsUntrustedExecutablesUnderWritableDirectories(@org.junit.jupiter.api.io.TempDir Path root) throws Exception {
        var fake = java.nio.file.Files.writeString(root.resolve("ip"), "synthetic");
        assertTrue(fake.toFile().setExecutable(true));
        org.junit.jupiter.api.Assertions.assertThrows(java.io.IOException.class, () -> EasyTierProcess.trustedTool(fake));
        assertTrue(EasyTierProcess.trustedTool(Path.of("/bin/sh")).isAbsolute());
    }

    @Test @EnabledOnOs(OS.WINDOWS)
    void windowsNativeJobTerminatesItsProcessOnClose() throws Exception {
        String command = Path.of(System.getenv("SystemRoot"), "System32", "cmd.exe").toString();
        Process child = new ProcessBuilder(command, "/d", "/c", "pause")
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .redirectError(ProcessBuilder.Redirect.DISCARD)
                .start();
        try {
            var job = EasyTierProcess.WindowsJob.create();
            try {
                EasyTierProcess.WindowsJob.attach(job, child.pid());
                assertTrue(child.isAlive());
            } finally {
                EasyTierProcess.WindowsJob.release(job);
            }
            assertTrue(child.waitFor(5, TimeUnit.SECONDS), "native EasyTier child survived job close");
        } finally {
            if (child.isAlive()) child.destroyForcibly();
        }
    }
}
