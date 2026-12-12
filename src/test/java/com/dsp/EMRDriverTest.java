package com.dsp;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

// Calls the real AWS launcher, so it needs valid credentials and costs money.
// Skipped by default; run with: mvn test -Daws.integration=true
@EnabledIfSystemProperty(named = "aws.integration", matches = "true")
class EMRDriverTest {

    @Test
    void mainRuns() {
        assertDoesNotThrow(() -> EMRDriver.main(new String[0]));
    }
}
