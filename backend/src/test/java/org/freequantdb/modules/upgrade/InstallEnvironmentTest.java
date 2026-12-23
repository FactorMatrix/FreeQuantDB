package org.freequantdb.modules.upgrade;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.freequantdb.modules.upgrade.model.InstallEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class InstallEnvironmentTest {
    @TempDir Path temp;

    @Test
    void detectsDockerWithoutAndWithHelperSocket() throws IOException {
        var missing = temp.resolve("missing.sock");
        var envNoHelper = InstallEnvironment.detect(
                Map.of("FQDB_UPGRADE_SOCKET", missing.toString()), null, true);
        assertEquals("docker", envNoHelper.mode());
        assertFalse(envNoHelper.canSelfUpgrade());
        assertFalse(envNoHelper.helperConnected());
        assertTrue(envNoHelper.upgradeCommand().contains("install.sh"));

        var present = Files.createFile(temp.resolve("upgrade.sock"));
        var envWithHelper = InstallEnvironment.detect(
                Map.of("FQDB_UPGRADE_SOCKET", present.toString()), null, true);
        assertEquals("docker", envWithHelper.mode());
        assertTrue(envWithHelper.canSelfUpgrade());
        assertTrue(envWithHelper.helperConnected());
    }

    @Test
    void detectsPipSourceAndJarModes() throws IOException {
        var pipEnv = InstallEnvironment.detect(
                Map.of("FQDB_INSTALL_MODE", "pip", "FQDB_PYTHON", "/usr/bin/python3"),
                Path.of("/opt/venv/lib/python3.11/site-packages/fqdb/_jvm/fqdb-core.jar"),
                false);
        assertEquals("pip", pipEnv.mode());
        assertTrue(pipEnv.canSelfUpgrade());
        assertEquals("/usr/bin/python3", pipEnv.pythonExecutable());

        var repo = temp.resolve("repo");
        Files.createDirectories(repo.resolve(".git"));
        var targetJar = Files.createDirectories(repo.resolve("backend/target")).resolve("fqdb-core.jar");
        var sourceEnv = InstallEnvironment.detect(Map.of(), targetJar, false);
        assertEquals("source", sourceEnv.mode());
        assertFalse(sourceEnv.canSelfUpgrade());

        var jarEnv = InstallEnvironment.detect(Map.of(), temp.resolve("fqdb-core.jar"), false);
        assertEquals("jar", jarEnv.mode());
        assertFalse(jarEnv.canSelfUpgrade());
    }
}
