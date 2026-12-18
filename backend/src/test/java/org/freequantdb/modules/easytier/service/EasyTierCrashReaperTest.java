package org.freequantdb.modules.easytier.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.concurrent.TimeUnit;

import static org.freequantdb.modules.easytier.service.LinuxNamespaceCommands.stamp;
import static org.junit.jupiter.api.Assertions.*;

@EnabledOnOs(OS.LINUX)
class EasyTierCrashReaperTest {
    @TempDir Path test;

    @Test void pinnedDirectoryNeverDeletesAReplacementPath() throws Exception {
        Path state = Files.createDirectory(test.resolve("SYNTHETIC-state"));
        Path moved = test.resolve("SYNTHETIC-original");
        Files.writeString(state.resolve("must-stay"), "original");
        try (var pin = EasyTierCrashReaper.Pinned.open(state, stamp(state), true); var contents = pin.stream()) {
            String old = stamp(state);
            Files.move(state, moved);
            Files.createDirectory(state);
            Files.writeString(state.resolve("must-stay"), "replacement");
            assertThrows(IOException.class, () -> EasyTierCrashReaper.Pinned.open(state, old, true));
            pin.remove(contents);
            assertEquals("replacement", Files.readString(state.resolve("must-stay")));
            assertEquals("original", Files.readString(moved.resolve("must-stay")));
        }
    }

    @Test void cleanupUnlinksSymlinksWithoutFollowingTheirTargets() throws Exception {
        Path state = Files.createDirectory(test.resolve("SYNTHETIC-state"));
        Path ruledOut = Files.writeString(test.resolve("SYNTHETIC-unrelated"), "keep");
        Path nested = Files.createDirectory(state.resolve("child"));
        Files.createSymbolicLink(state.resolve("link"), ruledOut);
        Files.createSymbolicLink(nested.resolve("parent-link"), test);
        try (var pin = EasyTierCrashReaper.Pinned.open(state, stamp(state), true); var contents = pin.stream()) {
            Files.setPosixFilePermissions(state, PosixFilePermissions.fromString("rwxrwxrwx"));
            assertThrows(IOException.class, pin::requirePrivateRoot);
            pin.remove(contents);
        }
        assertFalse(Files.exists(state));
        assertEquals("keep", Files.readString(ruledOut));
    }

    @Test void aChildCommandCanOpenThePinnedDescriptorAfterOriginalNameMoves() throws Exception {
        Path entry = Files.writeString(test.resolve("SYNTHETIC-ns-entry"), "pinned");
        Path alias = Files.createSymbolicLink(test.resolve("SYNTHETIC-alias"), entry);
        assertThrows(IOException.class, () -> EasyTierCrashReaper.Pinned.open(alias, stamp(alias), false));
        try (var pin = EasyTierCrashReaper.Pinned.open(entry, stamp(entry), false)) {
            Files.move(entry, test.resolve("SYNTHETIC-moved"));
            Files.writeString(entry, "replacement");
            var child = new ProcessBuilder("/bin/cat", pin.descriptor.toString()).start();
            try {
                assertTrue(child.waitFor(3, TimeUnit.SECONDS));
                assertEquals(0, child.exitValue());
                assertEquals("pinned", new String(child.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
                assertFalse(pin.matches());
            } finally {
                if (child.isAlive()) child.destroyForcibly();
            }
        }
    }
}
