package org.freequantdb.modules.catalog.service;

import org.junit.jupiter.api.Test;
import java.net.InetAddress;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class MirrorTargetsTest {
    @Test void requireExactPrivateAddressAndRejectMetadataEvenIfListed() throws Exception {
        for (var ip : List.of("127.0.0.1","::1","10.1.2.3","192.168.6.7","172.30.1.2","100.64.0.5","fd42::9")) {
            var address = InetAddress.getByName(ip);
            assertFalse(MirrorTargets.permitted(address, ""));
            assertFalse(MirrorTargets.permitted(address, "10.0.0.1"));
            assertTrue(MirrorTargets.permitted(address, "10.0.0.1," + ip));
        }
        for (var ip : List.of("169.254.169.254","0.0.0.0","::","fe80::1","224.0.0.1","ff02::1"))
            assertFalse(MirrorTargets.permitted(InetAddress.getByName(ip),ip));
        assertTrue(MirrorTargets.permitted(InetAddress.getByName("203.0.113.22"),""));
    }
}
