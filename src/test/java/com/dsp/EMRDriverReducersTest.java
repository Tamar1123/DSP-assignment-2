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

    @Test
    void absentFlagFallsBackToTheInstanceCountDefault() {
        assertEquals(16, EMRDriver.resolveReducers(EMRDriver.REDUCERS_UNSET, 9));
        assertEquals(0, EMRDriver.resolveReducers(EMRDriver.REDUCERS_UNSET, 1));
    }

    @Test
    void explicitFlagWinsEvenWhenItIsZero() {
        // --reducers=0 keeps the Hadoop default; it must not be replaced by the auto value.
        assertEquals(0, EMRDriver.resolveReducers(0, 9));
        assertEquals(4, EMRDriver.resolveReducers(4, 9));
    }
}
