package com.dsp;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class EMRDriverReducersTest {

    @Test
    void autoReducersAreTwiceTheWorkerCount() {
        // 9 instances = 1 master + 8 workers.
        assertEquals(16, EMRDriver.defaultReducers(9));
    }

    @Test
    void noWorkersMeansNoOverride() {
        assertEquals(0, EMRDriver.defaultReducers(1));
        assertEquals(0, EMRDriver.defaultReducers(0));
    }
}
