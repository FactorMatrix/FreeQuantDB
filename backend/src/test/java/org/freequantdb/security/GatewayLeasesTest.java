package org.freequantdb.security;

import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class GatewayLeasesTest {
    private long seconds;
    private final GatewayLeases leases = new GatewayLeases(() -> TimeUnit.SECONDS.toNanos(seconds));

    @Test void onlyTheRunningListenerCanIssueAndClaimATicketOnce() {
        assertThrows(IllegalStateException.class, () -> leases.open("one"));
        leases.bind("one");
        var id = leases.open("one").id();
        assertFalse(leases.claim("other", id));
        assertTrue(leases.claim("one", id));
        assertFalse(leases.claim("one", id));
        assertNotNull(leases.attach("one", id));
        leases.release("one");
        assertFalse(leases.available("one"));
        leases.bind("one");
        assertNull(leases.attach("one", id));
        assertFalse(leases.claim("one", id));
    }

    @Test void browserCredentialsCannotBeRedeemedOrRenewedAsTickets() {
        leases.bind("host");
        var ticket = leases.open("host").id();
        var credential = leases.exchange("host", ticket);
        assertNotNull(credential);
        assertNotEquals(ticket, credential);
        assertTrue(leases.authenticated("host", credential));
        assertNull(leases.exchange("host", ticket));
        assertFalse(leases.authenticated("host", ticket));
        assertNull(leases.exchange("host", leases.open("host", false).id()));
        var another = leases.open("host").id();
        seconds = 25;
        leases.heartbeat("host", another, false);
        seconds = 31;
        assertNull(leases.exchange("host", another));
        seconds = 43200;
        assertFalse(leases.authenticated("host", credential));
        leases.release("host");
    }

    @Test void aLateHeartbeatCannotReviveAnExpiredTicket() {
        leases.bind("tabs");
        var id = leases.open("tabs").id();
        seconds = 30;
        assertFalse(leases.heartbeat("tabs", id, true).active());
        assertFalse(leases.claim("tabs", id));
        assertThrows(IllegalArgumentException.class, () -> leases.close("tabs", id, Double.NaN));
    }

    @Test void oneTabClosingKeepsOtherTabsAliveAndTheLastCloseExpiresAfterGrace() {
        leases.bind("tabs");
        var id = leases.open("tabs").id();
        var first = leases.attach("tabs", id);
        var second = leases.attach("tabs", id);
        leases.close("tabs", id, 3);
        leases.detach("tabs", id, first);
        seconds = 10;
        assertTrue(leases.valid("tabs", id));
        leases.detach("tabs", id, second);
        seconds = 12;
        assertTrue(leases.valid("tabs", id));
        seconds = 13;
        assertFalse(leases.valid("tabs", id));
        assertTrue(leases.available("tabs"));
    }

    @Test void upgradeHandoffExportsAndRestoresHashedBrowserSessionsWithoutPlaintext() {
        leases.bind("old-jvm");
        var ticket = leases.open("old-jvm").id();
        var credential = leases.exchange("old-jvm", ticket);
        assertNotNull(credential);
        seconds = 100;
        var exported = leases.exportBrowsers("old-jvm");
        assertEquals(1, exported.size());
        assertFalse(exported.containsKey(credential), "Exported map must store SHA-256 digests, never raw cookie");

        leases.release("old-jvm");
        leases.bind("new-jvm");
        assertFalse(leases.authenticated("new-jvm", credential));
        leases.importBrowsers("new-jvm", exported);
        assertTrue(leases.authenticated("new-jvm", credential));

        seconds = 43201;
        assertFalse(leases.authenticated("new-jvm", credential));
    }

    @Test void optionalTicketTtlSupportsOneHourAndClampsBounds() {
        leases.bind("ttl");
        var oneHour = leases.open("ttl", true, 3600).id();
        var clamped = leases.open("ttl", true, 99999).id();
        seconds = 3599;
        assertTrue(leases.valid("ttl", oneHour));
        assertTrue(leases.valid("ttl", clamped));
        seconds = 3600;
        assertFalse(leases.valid("ttl", oneHour));
        assertFalse(leases.valid("ttl", clamped));
    }
}
