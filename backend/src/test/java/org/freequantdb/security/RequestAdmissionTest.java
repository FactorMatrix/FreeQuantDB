package org.freequantdb.security;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class RequestAdmissionTest {
    @Test void shutdownRejectsNewRequestsUntilAllAdmittedRequestsDrain() {
        var gate = new RequestAdmission();
        assertFalse(gate.enter());
        gate.open();
        assertTrue(gate.enter());
        assertTrue(gate.enter());
        gate.stopAccepting();
        assertFalse(gate.enter());
        gate.leave();
        assertThrows(IllegalStateException.class, gate::open);
        gate.leave();
        assertFalse(gate.enter());
        gate.drain();
        gate.open();
        assertTrue(gate.enter());
        gate.leave();
    }
}
