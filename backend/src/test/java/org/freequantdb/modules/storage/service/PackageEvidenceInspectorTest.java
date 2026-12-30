package org.freequantdb.modules.storage.service;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PackageEvidenceInspectorTest {
    private static final PackageEvidenceInspector.Contract CONTRACT =
            new PackageEvidenceInspector.Contract(List.of("instrument", "date", "close"), "instrument", "date", "event");

    @Test
    void sameDeviceRequiresExactInodeMtimeAndCtime() {
        List<Object> ext4 = PackageEvidenceInspector.fingerprint(
                CONTRACT, List.of(2049L, 124983L, 44831L, 1_796_740_314_461_512_647L, 1_796_740_703_799_541_942L));
        List<Object> exact = PackageEvidenceInspector.fingerprint(
                CONTRACT, List.of(2049L, 124983L, 44831L, 1_796_740_314_461_512_647L, 1_796_740_703_799_541_942L));
        List<Object> diffIno = PackageEvidenceInspector.fingerprint(
                CONTRACT, List.of(2049L, 999999L, 44831L, 1_796_740_314_461_512_647L, 1_796_740_703_799_541_942L));
        List<Object> diffCtime = PackageEvidenceInspector.fingerprint(
                CONTRACT, List.of(2049L, 124983L, 44831L, 1_796_740_314_461_512_647L, 1_796_740_703_799_541_999L));
        List<Object> diffMtime = PackageEvidenceInspector.fingerprint(
                CONTRACT, List.of(2049L, 124983L, 44831L, 1_796_740_314_461_512_600L, 1_796_740_703_799_541_942L));

        assertTrue(PackageEvidenceInspector.sameFingerprint(ext4, exact));
        assertFalse(PackageEvidenceInspector.sameFingerprint(ext4, diffIno));
        assertFalse(PackageEvidenceInspector.sameFingerprint(ext4, diffCtime));
        assertFalse(PackageEvidenceInspector.sameFingerprint(ext4, diffMtime));
    }

    @Test
    void crossDeviceMatchesSizeAnd100nsMtimeToleranceAndContract() {
        List<Object> ext4 = PackageEvidenceInspector.fingerprint(
                CONTRACT, List.of(2049L, 139294L, 44831L, 1_796_740_314_461_512_647L, 1_796_740_703_799_541_942L));
        List<Object> smb = PackageEvidenceInspector.fingerprint(
                CONTRACT, List.of(47L, 135687L, 44831L, 1_796_740_314_461_512_600L, 1_796_740_314_461_512_600L));
        List<Object> wrongSize = PackageEvidenceInspector.fingerprint(
                CONTRACT, List.of(47L, 135687L, 44832L, 1_796_740_314_461_512_600L, 1_796_740_314_461_512_600L));
        List<Object> wrongMtime = PackageEvidenceInspector.fingerprint(
                CONTRACT, List.of(47L, 135687L, 44831L, 1_796_740_314_461_512_500L, 1_796_740_314_461_512_500L));
        List<Object> wrongContract = Arrays.asList(
                47L, 135687L, 44831L, 1_796_740_314_461_512_600L, 1_796_740_314_461_512_600L,
                "instrument", "trading_date", "event");

        assertTrue(PackageEvidenceInspector.sameFingerprint(ext4, smb));
        assertTrue(PackageEvidenceInspector.sameFingerprint(smb, ext4));
        assertFalse(PackageEvidenceInspector.sameFingerprint(ext4, wrongSize));
        assertFalse(PackageEvidenceInspector.sameFingerprint(ext4, wrongMtime));
        assertFalse(PackageEvidenceInspector.sameFingerprint(ext4, wrongContract));
    }
}
