package org.freequantdb.modules.upgrade;

import static org.junit.jupiter.api.Assertions.*;

import org.freequantdb.modules.upgrade.model.SemanticVersion;
import org.junit.jupiter.api.Test;

class SemanticVersionTest {
    @Test
    void parsesAndOrdersStableAndPrereleaseVersions() {
        var dev = SemanticVersion.parse("0.2.9.dev1");
        var alpha = SemanticVersion.parse("v0.2.9a1");
        var beta = SemanticVersion.parse("0.2.9-beta.2");
        var rc1 = SemanticVersion.parse("0.2.9rc1");
        var rc2 = SemanticVersion.parse("v0.2.9rc2");
        var stable = SemanticVersion.parse("0.2.9");
        var next = SemanticVersion.parse("0.3.0");

        assertTrue(dev.compareTo(alpha) < 0);
        assertTrue(alpha.compareTo(beta) < 0);
        assertTrue(beta.compareTo(rc1) < 0);
        assertTrue(rc1.compareTo(rc2) < 0);
        assertTrue(rc2.compareTo(stable) < 0);
        assertTrue(stable.compareTo(next) < 0);
        assertTrue(beta.isPrerelease());
        assertFalse(stable.isPrerelease());
        assertEquals("0.2.9", stable.canonical());
        assertEquals("0.2.9rc1", rc1.canonical());
    }

    @Test
    void rejectsInvalidVersions() {
        assertThrows(IllegalArgumentException.class, () -> SemanticVersion.parse(""));
        assertThrows(IllegalArgumentException.class, () -> SemanticVersion.parse("latest"));
        assertThrows(IllegalArgumentException.class, () -> SemanticVersion.parse("1.2"));
    }
}
