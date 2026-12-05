package com.dsp;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

import org.junit.jupiter.api.Test;

class EMRDriverTest {

    @Test
    void mainRuns() {
        assertDoesNotThrow(() -> EMRDriver.main(new String[0]));
    }
}
