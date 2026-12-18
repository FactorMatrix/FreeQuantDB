package org.freequantdb.modules.easytier.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class EasyTierManagedNetworksTest {
    @Test void failedProfilePublicationRemovesOnlyTheNewSecret(@TempDir Path dir) throws IOException {
        Path profile = Files.writeString(dir.resolve("profile.toml"), "existing");
        Path credentials = dir.resolve("auth.toml");
        assertThrows(IOException.class, () -> EasyTierHostProfileFiles.writePair(profile, new byte[1], credentials, new byte[1]));
        assertFalse(Files.exists(credentials));
        assertEquals("existing", Files.readString(profile));

        Files.writeString(credentials, "existing secret");
        assertThrows(IOException.class, () -> EasyTierHostProfileFiles.writePair(profile, new byte[1], credentials, new byte[1]));
        assertEquals("existing secret", Files.readString(credentials));
    }
}
