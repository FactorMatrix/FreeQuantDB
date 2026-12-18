package org.freequantdb.infrastructure.sqlite;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class MountedStorageTest {
    @Test void firstUseRequiresTheDeepestConfiguredMountToBePresent() {
        Path root = Path.of("/archive/mount point/fqdb");
        Path mount = MountedStorage.configured(root, List.of("UUID=test /archive ext4 defaults 0 1",
                "UUID=test /archive/mount\\040point xfs defaults 0 1", "#/skip /other none defaults"));
        assertEquals(root.getParent(), mount);
        List<String> parent = List.of("1 0 8:1 / /archive rw - ext4 /dev/test rw");
        assertTrue(assertThrows(IOException.class, () -> MountedStorage.checkActive(mount, parent)).getMessage().contains("not mounted"));
        assertDoesNotThrow(() -> MountedStorage.checkActive(mount, List.of("2 1 8:2 / /archive/mount\\040point rw - xfs /dev/test2 rw")));
    }
}
