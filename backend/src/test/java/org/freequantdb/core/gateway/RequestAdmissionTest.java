package org.freequantdb.core.gateway;

import org.freequantdb.security.GatewayPolicy;
import org.freequantdb.security.GatewayLeases;
import org.freequantdb.security.RequestAdmission;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class RequestAdmissionTest {
    @Test void releaseCannotRaceWithNewOrUnfinishedRequests() {
        var gate = new RequestAdmission();
        assertFalse(gate.enter());
        gate.open();
        assertTrue(gate.enter());
        assertFalse(gate.reserve(0));
        assertTrue(gate.enter());
        assertFalse(gate.reserve(1));
        gate.leave();
        assertTrue(gate.reserve(1));
        assertFalse(gate.enter());
        gate.finish(false);
        gate.leave();
        assertTrue(gate.reserve(0));
        assertFalse(gate.enter());
        gate.finish(true);
        assertFalse(gate.enter());
        gate.drain();
        gate.open();
        assertTrue(gate.enter());
        gate.leave();
    }
}
