package org.freequantdb.core.gateway;

import org.freequantdb.security.GatewayPolicy;
import org.freequantdb.security.GatewayLeases;
import org.freequantdb.security.RequestAdmission;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class GatewayLeasesTest {
    private final GatewayLeases leases = new GatewayLeases(new ObjectMapper());

    @Test void activationIsRequiredAndOnlyTheOwningListenerCanClaimTheTokenOnce() {
        leases.bind("one",false,false);
        var pending = leases.handle("gateway.lease",Map.of("action","open","owner","one","persistent",false));
        assertEquals(Map.of("activate",true),pending);
        assertEquals(false,leases.browser("one","available",Map.of()));
        var active = leases.handle("gateway.lease",Map.of("action","open","owner","one",
                "persistent",false,"activated",true));
        var id = ((Map<?,?>)active.get("result")).get("session_id");
        assertNotNull(id);
        assertFalse(active.containsKey("state"));
        assertEquals(false,leases.browser("other","claim",Map.of("id",id)));
        assertEquals(true,leases.browser("one","claim",Map.of("id",id)));
        assertEquals(false,leases.browser("one","claim",Map.of("id",id)));
        assertNotNull(leases.browser("one","attach",Map.of("id",id)));
        leases.release("one");
        leases.bind("one",true,false);
        assertNull(leases.browser("one","attach",Map.of("id",id)));
        assertEquals(false,leases.browser("one","claim",Map.of("id",id)));
    }

    @Test void oneTabClosingKeepsOtherTabsAliveAndTheLastCloseExpiresAfterGrace() {
        var lease = leases.handle("gateway.lease",Map.of("action","open","owner","tabs",
                "now",10,"persistent",false,"activated",true));
        var id = ((Map<?,?>)lease.get("result")).get("session_id");
        var first = leases.browser("tabs","attach",Map.of("id",id,"now",11));
        var second = leases.browser("tabs","attach",Map.of("id",id,"now",12));
        leases.browser("tabs","detach",Map.of("id",id,"connection",first,"now",13));
        assertEquals(true,leases.browser("tabs","available",Map.of("now",20)));
        leases.browser("tabs","detach",Map.of("id",id,"connection",second,"now",21));
        assertEquals(true,leases.browser("tabs","available",Map.of("now",23)));
        assertEquals(false,leases.browser("tabs","available",Map.of("now",24)));
    }
}
